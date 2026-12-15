# frozen_string_literal: true

require "json"
require "net/http"
require "openssl"
require "securerandom"
require "uri"

require_relative "errors"
require_relative "session_protection"
require_relative "version"
require_relative "configuration"
require_relative "credentials"
require_relative "logging"
require_relative "retry_policy"
require_relative "operations"
require_relative "pagination"
require_relative "generated/errors"
require_relative "generated/ops"

module ClickHouse
  module Loom
    # The server used when neither base_url: nor LOOM_BASE_URL is set.
    DEFAULT_BASE_URL = "http://localhost:7777"

    SDK_IDENT = "loom-ruby/#{VERSION}"

    # What memory.set answers.
    SetResult = Struct.new(:memory_id, :version, :content_sha256, :status, :noop, keyword_init: true)

    # What memory.get answers. +found+ is false when no live row holds the key; the
    # other fields are then empty.
    Memory = Struct.new(:found, :memory_id, :value, :memory_type, :version, :tags, keyword_init: true)

    # One ranked memory of a search.
    SearchHit = Struct.new(:memory_key, :memory_type, :content_excerpt, :similarity, :version, keyword_init: true)

    # What memory.search answers: the ranked +results+, best first, and +degraded+, one
    # "provider: effect (kind)" note per fallback the answer was served from, empty when
    # there was none.
    SearchResult = Struct.new(:results, :degraded, keyword_init: true)

    # What memory.delete answers. +found+ is false when no live row of the key exists
    # in the namespace; +tombstoned+ is true when a tombstone was written over one.
    DeleteResult = Struct.new(:found, :tombstoned, :version, keyword_init: true)

    # Calls every Loom operation as one org, namespace and agent.
    #
    # client.memory.set(memory_key: "k", value: "v") posts /v1/memory.set: one method per
    # served op, generated from the server's registry (Generated::OPS) and grouped by the
    # op name's first segment. The org, namespace and agent are bound once and sent with
    # every call; a keyword of the same name overrides one for that call, and a blank one
    # is left out of the body, so the server's default applies. set, get, search and
    # delete are the hand-written memory calls with typed answers.
    #
    # A call is resent as RetryPolicy describes, a 429 is waited out, and an op the server
    # deduplicates gets one Idempotency-Key that every resend repeats. The client does not
    # follow redirects, so a memory body and token never go to another origin: a 3xx
    # answer raises an Error.
    #
    # Given a session protection store (see SessionProtection), the client checks every
    # answer for the mirrored mark before it returns it, and refuses a call the
    # application sends on its own once the store reads protected.
    class Client
      include Generated::GroupAccessors

      # Raised before the request went out: resending cannot run the op twice.
      UNSENT_ERRORS = [Errno::ECONNREFUSED, Errno::EHOSTUNREACH, Errno::ENETUNREACH, Errno::EADDRNOTAVAIL,
                       SocketError, Net::OpenTimeout].freeze
      NETWORK_ERRORS = [SystemCallError, SocketError, IOError, Timeout::Error, Net::ProtocolError,
                        OpenSSL::SSL::SSLError].freeze
      # What an attempt returns for an answer a client with a store could not read. The
      # answer is refused by the caller of the attempt, after the attempt's rescue ended.
      UNCHECKED = Object.new.freeze
      # The three bytes of a UTF-8 byte order mark, compared as bytes whatever a body is tagged.
      BYTE_ORDER_MARK = "\xEF\xBB\xBF".b.freeze
      # The Arrays and Hashes an argument nests inside one another. Lower than
      # SessionProtection::DEPTH_LIMIT, which bounds an answer: the generator recurses once
      # for each level, and a value that holds itself recurses to the bound before it is
      # refused.
      WRITE_DEPTH_LIMIT = 256
      private_constant :UNCHECKED, :BYTE_ORDER_MARK, :WRITE_DEPTH_LIMIT

      # The bound identity sent with every call ("org", "namespace", "agent"; blank ones left out).
      attr_reader :identity
      # The server every call goes to, and the resolved RetryPolicy.
      attr_reader :base_url, :retry_policy

      # Each argument left nil takes ClickHouse::Loom.configure's value, then the environment
      # (LOOM_BASE_URL, LOOM_API_KEY), then the default: http://localhost:7777 and no
      # Authorization header, which a server with auth off accepts.
      #
      # The credential, first found wins: +token_provider+, +api_key+, the configured
      # token_provider, the configured api_key, LOOM_API_KEY, then the first line of
      # ~/.loom/token (see Credentials). Passing both +api_key+ and +token_provider+ raises
      # ArgumentError. A provider is asked for a token on every request, and once more
      # after a 401. +retry_policy+ is a
      # Hash of RetryPolicy fields set over the configured policy ({ max_attempts: 1 }
      # disables retries); +rate_limit_max_wait+ is the seconds one call may spend waiting
      # out 429 answers (default 15, 0 raises the first). +logger+ and +log_level+ turn on
      # logging (see Logging; off unless a logger is given). +sleeper+ is called with the
      # seconds to wait between attempts (a test seam; default Kernel#sleep).
      #
      # +session_protection+ is the conversation's store (see SessionProtection for its
      # contract): with one, every answer is checked for the mirrored mark before it is
      # returned, and a call made with automatic_capture is refused once the store reads
      # anything but :clean. +declare_session_protection+ true also sends the
      # X-Loom-Session-Protection header with every request; it needs a store. Neither
      # has a ClickHouse::Loom.configure default: a store belongs to one conversation. A
      # declaration that is not true or false, a store without read and mark, and the
      # declaration without a store each raise ArgumentError.
      def initialize(base_url: nil, api_key: nil, token_provider: nil, org: nil, namespace: nil, agent: nil,
                     open_timeout: nil, read_timeout: nil, retry_policy: nil, rate_limit_max_wait: nil, logger: nil,
                     log_level: nil, sleeper: nil, session_protection: nil, declare_session_protection: false)
        bind_session_protection(session_protection, declare_session_protection)
        config = Loom.configuration
        @base_url = first_non_blank(base_url, config.base_url, ENV.fetch("LOOM_BASE_URL", nil),
                                    DEFAULT_BASE_URL).sub(%r{/+\z}, "").freeze
        resolve_credential(config, api_key, token_provider)
        @identity = { "org" => first_non_blank(org, config.org),
                      "namespace" => first_non_blank(namespace, config.namespace),
                      "agent" => first_non_blank(agent, config.agent) }.compact.freeze
        @open_timeout = open_timeout || config.open_timeout || 10
        @read_timeout = read_timeout || config.read_timeout || 60
        @retry_policy = RetryPolicy.resolve(RetryPolicy.default, config.retry_policy, "ClickHouse::Loom.configure")
        @retry_policy = RetryPolicy.resolve(@retry_policy, retry_policy, "Client")
        @rate_limit_max_wait = Float(rate_limit_max_wait || config.rate_limit_max_wait || 15)
        @sleeper = sleeper || ->(seconds) { sleep(seconds) }
        @log = Logging.logger_for(logger || config.logger, log_level || config.log_level)
        @groups = {}
        @run_label = nil
      end

      # A client that labels every call it makes with a run: each request, every attempt of
      # a resent call included, carries X-Loom-Run-Id, and the server lists the call under
      # that run. The label adds nothing to a call's body, so a read is not filtered by it.
      # The copy shares this client's settings and its session protection; this client
      # stays unlabelled.
      #
      # +run_id+ is stripped. An id that is then empty, or that holds a character outside
      # printable ASCII, cannot be a header value: the copy sends no header and its calls
      # are made unlabelled.
      def with_run(run_id)
        dup.tap { |bound| bound.send(:bind_run, run_id) }
      end

      # The ops of one group: client.op_group("memory") is client.memory.
      def op_group(name)
        @groups[name.to_s] ||= Generated::GROUPS.fetch(name.to_s).new(self)
      end

      # Posts +input+ (a Hash) over the bound identity to /v1/<op> and returns the decoded
      # answer. An op the generated table does not know (a newer server) is sent as it is:
      # no Idempotency-Key unless one is given, and resent only when it provably never ran.
      # A request that asks the op for another time and gets an answer with no coverage
      # block raises PastTimeNotAnswered: that server served today's state.
      #
      # Each argument of +input+ is sent when its Arrays and Hashes nest at most 256 inside
      # one another. A deeper one, or one that holds itself, raises ArgumentError before
      # anything is sent and before the store is read.
      #
      # +automatic_capture+ (any truthy value) says the application sends this call on its
      # own, from a callback, a background job or a hook, and no agent chose it. Before
      # each attempt of such a call of a session-content op (Generated::SESSION_CONTENT_OPS),
      # or of an op the generated table does not know, the client reads its store and
      # raises AutomaticCaptureSuppressed once it reads anything but :clean; a client
      # without a store raises SessionProtectionUnavailable. Nothing is sent either way.
      def call(op, input = nil, idempotency_key: nil, retry_policy: nil, automatic_capture: false)
        spec = Generated::OPS[op]
        sent = @identity.merge((input || {}).transform_keys(&:to_s))
        policy = RetryPolicy.resolve(@retry_policy, retry_policy, "call #{op}")
        headers = request_headers(spec, idempotency_key)
        answer = send_with_retries(op, spec, request_body(op, sent), headers, policy, automatic_capture)
        require_coverage(op, sent, answer, headers["X-Request-Id"])
        answer
      end

      # Walks a cursor-paginated op page by page and returns a lazy Enumerator of its rows;
      # see Pagination.paginate. The block fetches one page for the cursor it is given:
      #
      #   client.paginate { |cursor| client.knowledge.list(limit: 50, cursor: cursor) }.first(200)
      def paginate(max_pages: nil, &fetch_page)
        Pagination.paginate(max_pages: max_pages, &fetch_page)
      end

      # Saves +value+ under +key+: plain text, or any Hash, Array or scalar. Writing a
      # key that already holds a row adds a new version. +memory_type+ left nil lets the
      # server use "semantic".
      def set(key, value, memory_type: nil, tags: nil)
        body = { memory_key: key, value: value, memory_type: memory_type, tags: tags }.compact
        out = call("memory.set", body)
        SetResult.new(memory_id: out["memory_id"], version: out["version"],
                      content_sha256: out["content_sha256"], status: out["status"], noop: out["noop"] == true)
      end

      # Reads the live row of +key+: under the client's agent first, then the same
      # user's row under any agent. A missing key is not an error: +found+ is false.
      def get(key)
        out = call("memory.get", { memory_key: key })
        Memory.new(found: out["found"] == true, memory_id: out["memory_id"], value: out["value"],
                   memory_type: out["memory_type"], version: out["version"], tags: Array(out["tags"]))
      end

      # Ranks the memories that answer +query+. With no agent bound, it reads every
      # agent's rows in the namespace; with one, only that agent's. +top_k+ left nil lets
      # the server use 5; +tags+ keeps only rows carrying any of them. With no argument at
      # all it is the search.* group (client.search.query(...)), like every other group.
      def search(query = nil, top_k: nil, memory_type: nil, tags: nil)
        return op_group("search") if [query, top_k, memory_type, tags].all?(&:nil?)

        body = { query: query, top_k: top_k, memory_type: memory_type, tags: tags }.compact
        out = call("memory.search", body)
        hits = Array(out["results"]).map do |h|
          SearchHit.new(memory_key: h["memory_key"], memory_type: h["memory_type"],
                        content_excerpt: h["content_excerpt"], similarity: h["similarity"], version: h["version"])
        end
        SearchResult.new(results: hits, degraded: Array(out["degraded"]))
      end

      # Tombstones the live row of +key+, tried under the client's agent first, then the
      # same user's row under any agent.
      def delete(key)
        out = call("memory.delete", { memory_key: key })
        DeleteResult.new(found: out["found"] == true, tombstoned: out["tombstoned"] == true, version: out["version"])
      end

      # Names the server and the identity, never the token.
      def inspect
        "#<#{self.class.name} #{@base_url} #{@identity.map { |k, v| "#{k}=#{v}" }.join(" ")}>"
      end

      private

      # Checks the two session protection arguments and keeps the latch over the store.
      # A store that is not one, or a declaration with nothing to keep it, builds no
      # client: it would otherwise protect nothing without saying so.
      def bind_session_protection(store, declare)
        unless [true, false, nil].any? { |allowed| allowed.equal?(declare) }
          raise ArgumentError, "Client: declare_session_protection must be true or false"
        end
        unless store.nil? || (store.respond_to?(:read) && store.respond_to?(:mark))
          raise ArgumentError, "Client: session_protection must respond to read and mark"
        end
        if declare && store.nil?
          raise ArgumentError, "Client: declare_session_protection needs a session_protection store"
        end

        @protection = store.nil? ? nil : SessionProtection::Latch.new(store)
        @declare_protection = declare == true && !@protection.nil?
      end

      # The JSON of one request. The request object is the level above its arguments, so
      # the generator's bound is one more than an argument's.
      def request_body(op, sent)
        JSON.generate(sent, max_nesting: WRITE_DEPTH_LIMIT + 1)
      rescue JSON::NestingError
        raise ArgumentError, "#{op}: an argument nests arrays and objects more than #{WRITE_DEPTH_LIMIT} deep"
      end

      def request_headers(spec, idempotency_key)
        headers = { "Content-Type" => "application/json", "Accept" => "application/json",
                    "User-Agent" => SDK_IDENT, "X-Loom-SDK" => SDK_IDENT, "X-Request-Id" => SecureRandom.uuid }
        headers["Authorization"] = "Bearer #{@api_key}" if @api_key
        headers["X-Loom-Run-Id"] = @run_label if @run_label
        headers[SessionProtection::HEADER] = SessionProtection::DECLARATION if @declare_protection
        # The server keeps no replay of a read-only op: its resend just runs again.
        key = idempotency_key || (SecureRandom.uuid if spec&.deduplicated?)
        headers["Idempotency-Key"] = key.to_s if key
        headers
      end

      # Sets the run of a copy made by with_run. The copy gets its own group cache: a group
      # holds the client it was made for, so the parent's groups would call unlabelled.
      def bind_run(run_id)
        @run_label = run_label(run_id)
        @groups = {}
      end

      # +run_id+ as an X-Loom-Run-Id value, or nil when it cannot be one.
      def run_label(run_id)
        text = run_id.to_s
        # A non-ASCII id is never sent, and an ASCII one is safe to strip whatever its encoding.
        return nil unless text.ascii_only?

        label = text.strip
        label unless label.empty? || label.match?(/[^\x20-\x7E]/)
      end

      # One call: attempts until an answer to return or an error to raise. Every attempt
      # sends the same body and headers, so the same Idempotency-Key and X-Request-Id.
      # +automatic+ is the call's automatic_capture: such a call is checked against the
      # store before every attempt, since an answer may have marked it in between.
      def send_with_retries(op, spec, body, headers, policy, automatic)
        state = { op: op, attempt: 1, sent: 0, slept: 0.0, paced: 0.0, started: now,
                  request_id: headers["X-Request-Id"] }
        loop do
          headers["X-Loom-Retry-Count"] = state[:sent].to_s
          provider_bearer(headers, state) if @token_provider
          automatic_allowed!(op, spec) if automatic
          state[:sent] += 1
          response = attempt(op, spec, body, headers, policy, state)
          next if response.nil?
          # Here and not in the attempt's rescue: the error rescued there is not current while the store runs.
          refuse_answer if response.equal?(UNCHECKED)

          # Before the answer is decoded, kept as a refusal or put in an error.
          observe_answer(response)
          return succeeded(op, response, state) if response.is_a?(Net::HTTPSuccess)

          # The server's echo of X-Request-Id, else the id this call sent (an error answer may not echo it).
          request_id = response["X-Request-Id"] || headers["X-Request-Id"]
          error = Error.from_response(op, response.code.to_i, response.body, request_id,
                                      response["Retry-After"], idempotent: spec&.idempotent == true)
          next if reauthenticate?(response, error, state)
          next if resend_after_answer?(response, error, spec, policy, state)

          raise error
        rescue Error, SessionProtectionUnavailable, AutomaticCaptureSuppressed => e
          @log.error("#{op} failed after #{elapsed_ms(state)} ms: #{describe(e)} (rid=#{state[:request_id]})")
          raise
        end
      end

      # Refuses a call the application sends on its own when +op+ is session content and
      # the store does not read clean. An op the generated table lacks (a newer server's)
      # counts as session content. A client with no store has nothing that can say the
      # session is clean, so it refuses too.
      def automatic_allowed!(op, spec)
        return if spec && !Generated::SESSION_CONTENT_OPS.include?(op)
        raise SessionProtectionUnavailable.new, cause: nil if @protection.nil?
        raise AutomaticCaptureSuppressed.new, cause: nil if @protection.protected?
      end

      # Checks one answer for the mirrored mark before any byte of it reaches the caller.
      # A marked answer is released only after the store confirms the protected state. An
      # answer that cannot be checked is withheld and marks the store. Not named observe:
      # that is the accessor of the observe.* group.
      def observe_answer(response)
        return if @protection.nil?

        marked = begin
          carries_mark?(response)
        rescue StandardError
          nil
        end
        # After the rescue: the error rescued there is not current while the store runs, and
        # a mark the store did not confirm is not tried twice.
        refuse_answer if marked.nil?
        @protection.mark! if marked
      end

      # Whether the answer's body carries the mark. Raises for a body that is not UTF-8,
      # that starts with a byte order mark or that is not one JSON object, a mark that is
      # not a Boolean and an answer past the walk's limits. An empty body is nothing to
      # check only where the status has none.
      def carries_mark?(response)
        text = response.body.to_s
        if text.empty?
          return false if %w[204 304].include?(response.code)

          raise SessionProtectionUnavailable.new, cause: nil
        end
        # The client makes both checks itself, so no parser's reading of such a body decides.
        raise SessionProtectionUnavailable.new, cause: nil unless text.dup.force_encoding(Encoding::UTF_8).valid_encoding?
        raise SessionProtectionUnavailable.new, cause: nil if text.b.start_with?(BYTE_ORDER_MARK)

        parsed = SessionProtection.decode_answer(text)
        raise SessionProtectionUnavailable.new, cause: nil unless parsed.is_a?(Hash)

        SessionProtection.marked?(parsed)
      end

      # Withholds an answer that could not be checked. It may have carried mirrored text,
      # so the store is marked; whether the store confirms changes nothing here. Called
      # after the rescue that found the answer unreadable has ended: the error rescued
      # there quotes the answer, and Ruby attaches the current error as the cause of
      # anything raised meanwhile, an error that leaves the store included.
      def refuse_answer
        begin
          @protection.mark!
        rescue SessionProtectionUnavailable
          nil
        end
        raise SessionProtectionUnavailable.new, cause: nil
      end

      # The credential, first found wins: the token_provider: argument, the api_key:
      # argument, the configured token_provider, the configured api_key, LOOM_API_KEY, then
      # ~/.loom/token. Blank keys count as unset.
      def resolve_credential(config, api_key, token_provider)
        if token_provider && !api_key.to_s.strip.empty?
          raise ArgumentError, "Client: pass api_key or token_provider, not both"
        end

        @token_provider = token_provider
        # An exported but empty LOOM_API_KEY must not send "Bearer " and turn a clear 401 into a puzzle.
        @api_key = first_non_blank(api_key) unless @token_provider
        @token_provider ||= config.token_provider unless @api_key
        unless @api_key || @token_provider
          @api_key = first_non_blank(config.api_key, ENV.fetch("LOOM_API_KEY", nil)) || Credentials.token_from_file
        end
        Credentials.check_origin!(@token_provider, @base_url) if @token_provider
      end

      # Sets the Authorization header from the provider before an attempt: a fresh token
      # after a 401, and none when the provider has nothing to send. A provider with no
      # fresh token (it returns the refused one) leaves the 401 standing. The provider's
      # origin is checked again after each token it hands out, so a provider that moved to
      # another server since construction never has its token sent here.
      def provider_bearer(headers, state)
        refused = state.delete(:refused)
        bearer = Credentials.provider_token(@token_provider, refused)
        Credentials.check_origin!(@token_provider, @base_url)
        raise state[:refusal] if refused && bearer == refused

        state[:bearer] = bearer
        if bearer.empty?
          headers.delete("Authorization")
        else
          headers["Authorization"] = "Bearer #{bearer}"
        end
      end

      # A 401 to a provider's token is sent once more with a fresh one: the token may have
      # expired, been revoked or rotated. The server refused before running the op, so this
      # is no policy retry and spends no attempt.
      def reauthenticate?(response, error, state)
        return false unless @token_provider && response.code.to_i == 401
        return false if state[:bearer].to_s.empty? || state[:reauthed]

        state[:reauthed] = true
        state[:refused] = state[:bearer]
        state[:refusal] = error
        @log.info("#{state[:op]} 401; retrying once with a fresh token (rid=#{state[:request_id]})")
        true
      end

      # Raises when +sent+ asked +op+ for another time and +answer+ has no coverage block.
      # An op whose answer never carries the block is not checked.
      def require_coverage(op, sent, answer, request_id)
        fields, block = Generated::PAST_TIME_OPS[op]
        return if fields.nil? || !answer.is_a?(Hash) || !answer[block].nil?

        asked = fields.reject { |field| sent[field].nil? }
        return if asked.empty?

        raise PastTimeNotAnswered.new(op, asked, block, status: 200, request_id: request_id)
      end

      # The decoded answer of a 2xx, and its summary line.
      def succeeded(op, response, state)
        out = decode(op, response)
        rid = response["X-Request-Id"] || state[:request_id]
        # The last attempt's own time, as the TypeScript and Python SDKs report it: not
        # the backoff and 429 waits before it.
        @log.info("#{op} #{response.code} #{elapsed_ms(state, :attempt_started)} ms attempts=#{state[:sent]} rid=#{rid}")
        out
      end

      # The answer of one attempt, nil after a connection failure the policy resends, or
      # UNCHECKED for an answer a client with a store could not read.
      def attempt(op, spec, body, headers, policy, state)
        state[:attempt_started] = now
        state[:answering] = false
        @log.debug("#{op} → POST #{@base_url}/v1/#{op} attempt #{state[:attempt]} waits #{(@read_timeout * 1000).round} " \
                   "ms bytes #{body.bytesize} #{Logging.redact_headers(headers)}")
        post(op, body, headers, state)
      rescue *NETWORK_ERRORS => e
        # An answer whose head arrived and whose body did not cannot be checked.
        return UNCHECKED if @protection && state[:answering]
        # A TLS failure (certificate verification stays on) does not pass by resending.
        raise Error.network(op, e) if e.is_a?(OpenSSL::SSL::SSLError)

        unsent = UNSENT_ERRORS.any? { |klass| e.is_a?(klass) }
        # A timeout or a cut-off answer may follow a write: resent only where the server dedups.
        resend = unsent ? policy.retry_connection_errors : may_rerun?(policy, spec)
        # The error raised in the end stays not retryable either way, as before: the call may have run.
        raise Error.network(op, e) unless resend && pause_before_next(policy, state, nil, e.message)

        nil
      rescue StandardError => e
        # With a store, an answer that is not HTTP or that failed after its head cannot be
        # checked either; the error's message quotes what the peer sent.
        unreadable = state[:answering] || e.is_a?(Net::HTTPBadResponse) || e.is_a?(Net::HTTPHeaderSyntaxError)
        raise unless @protection && unreadable

        UNCHECKED
      end

      def resend_after_answer?(response, error, spec, policy, state)
        status = response.code.to_i
        return wait_out_rate_limit(response, state) if status == 429
        return false unless policy.statuses.include?(status) && !NEVER_RETRIED.key?(error.code)
        # Only the server's configuration class stops a resend; retryable false alone does
        # not (an INTERNAL_ERROR on an idempotent op is worth one).
        return false if error.detail["category"] == "configuration"
        return false unless spec&.idempotent || status == 408 || NEVER_RAN_CODES.include?(error.code)

        why = error.code.empty? ? status.to_s : "#{status} #{error.code}"
        pause_before_next(policy, state, RetryAfter.parse(response["Retry-After"] || error.detail["retry_after_s"]), why)
      end

      # A 429 is pacing, not a retry: wait the Retry-After (1 s when absent, zero, past or over
      # 60 s; at least 0.1 s) while the call's rate_limit_max_wait allows, and send again.
      def wait_out_rate_limit(response, state)
        wait = RetryAfter.for_rate_limit(response["Retry-After"])
        return false unless @rate_limit_max_wait.positive? && state[:paced] + wait <= @rate_limit_max_wait

        state[:paced] += wait
        @log.warn("#{state[:op]} 429 rate limited; waiting #{(wait * 1000).round} ms (rid=#{state[:request_id]})")
        @sleeper.call(wait)
        true
      end

      def may_rerun?(policy, spec)
        policy.retry_timeouts == :always || (policy.retry_timeouts == :idempotent && spec&.deduplicated?)
      end

      # Sleeps before the next attempt and counts it, or returns false when the policy says
      # stop: attempts spent, or the backoff budget. +hint+ is the server's wait in seconds;
      # +why+ names what is retried in the log line.
      def pause_before_next(policy, state, hint, why)
        return false if state[:attempt] >= policy.max_attempts

        delay = policy.backoff_delay(state[:attempt])
        delay = hint if policy.respect_retry_after && hint && hint <= policy.max_retry_after
        if delay > policy.total_backoff_budget - state[:slept]
          @log.warn("#{state[:op]}: backoff budget of #{(policy.total_backoff_budget * 1000).round} ms spent; giving up")
          return false
        end

        @log.warn("#{state[:op]} attempt #{state[:attempt]}/#{policy.max_attempts} #{why}; retrying in " \
                  "#{(delay * 1000).round} ms (rid=#{state[:request_id]})")
        @sleeper.call(delay)
        state[:slept] += delay
        state[:attempt] += 1
        true
      end

      # The decoded 2xx answer.
      def decode(op, response)
        parsed = parse_object(response.body)
        raise Error.invalid_response(op, response.code.to_i, response.body, response["X-Request-Id"]) if parsed.nil?

        parsed
      end

      def post(op, body, headers, state)
        uri = URI("#{@base_url}/v1/#{op}")
        request = Net::HTTP::Post.new(uri)
        headers.each { |name, value| request[name] = value }
        request.body = body
        Net::HTTP.start(uri.hostname, uri.port, use_ssl: uri.scheme == "https",
                                                open_timeout: @open_timeout, read_timeout: @read_timeout) do |http|
          # The block runs once the answer's head is read and before its body is.
          http.request(request) { state[:answering] = true }
        end
      end

      # A 2xx answer is decoded as the check of a client with a store decodes it.
      def parse_object(text)
        parsed = SessionProtection.decode_answer(text.to_s)
        parsed.is_a?(Hash) ? parsed : nil
      rescue JSON::ParserError
        nil
      end

      # An error as a log line names it: its class, code and status, never its message.
      # An error that is not an Error has neither, so its class is the whole of it.
      def describe(error)
        name = error.class.name.split("::").last
        return name unless error.is_a?(Error)

        name += " #{error.code}" unless error.code.to_s.empty?
        name += " (#{error.status})" unless error.status.to_i.zero?
        name
      end

      def now
        Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def elapsed_ms(state, from = :started)
        ((now - state[from]) * 1000).round
      end

      def first_non_blank(*values)
        values.map { |v| v.to_s.strip }.find { |v| !v.empty? }
      end
    end
  end
end
