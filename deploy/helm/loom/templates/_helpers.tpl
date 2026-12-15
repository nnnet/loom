{{- define "loom.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "loom.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* `<fullname>-<suffix>` within `max` characters (63; a StatefulSet's 52, as
its pods get a `<name>-<hash>` label): the fullname is cut first, so a long
release still gets valid Job, StatefulSet and label names. */}}
{{- define "loom.suffixed" -}}
{{- $full := include "loom.fullname" .root -}}
{{- $max := int (.max | default 63) -}}
{{- printf "%s-%s" ($full | trunc (int (sub (sub $max 1) (len .suffix))) | trimSuffix "-") .suffix -}}
{{- end }}

{{- define "loom.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "loom.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "loom.selectorLabels" -}}
app.kubernetes.io/name: {{ include "loom.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/* The extractor's pods carry a name of their own, never the selector labels
above: every policy, Service and Deployment that selects Loom's pods would take
them in too, and the web pods' NetworkPolicy would open their egress. */}}
{{- define "loom.extractorName" -}}
{{- include "loom.suffixed" (dict "root" . "suffix" "extractor") }}
{{- end }}

{{- define "loom.extractorSelectorLabels" -}}
app.kubernetes.io/name: {{ include "loom.name" . | trunc 53 | trimSuffix "-" }}-extractor
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "loom.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "loom.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- /* The Secret the pods read: secrets.existingSecret, else the release's own. `--set
secrets.existingSecret=0` arrives as an int, and `not` on that reads 0 as absent, so
read the string form, as `loom.claimName` does for a claim. Quote the name where it is
emitted: an unquoted 12345 is a YAML integer, and Kubernetes wants a string. */}}
{{- define "loom.existingSecret" -}}
{{- include "loom.claimName" .Values.secrets.existingSecret -}}
{{- end }}

{{- define "loom.secretName" -}}
{{- default (include "loom.fullname" .) (include "loom.existingSecret" .) }}
{{- end }}

{{- define "loom.image" -}}
{{- if .Values.image.digest }}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest }}
{{- else }}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
{{- end }}

{{- define "loom.chHost" -}}
{{- if .Values.devClickhouse.enabled }}
{{- include "loom.suffixed" (dict "root" . "suffix" "clickhouse" "max" 52) }}
{{- else }}
{{- required "clickhouse.host is required (or devClickhouse.enabled for a test cluster)" .Values.clickhouse.host }}
{{- end }}
{{- end }}

{{/* The probe is chart-owned even when disabled: an envFrom source cannot enable it. */}}
{{- define "loom.cellProbePort" -}}
{{- $block := dict -}}
{{- if hasKey .Values "cellProbe" -}}
{{- $raw := get .Values "cellProbe" -}}
{{- if not (kindIs "invalid" $raw) -}}
{{- if not (kindIs "map" $raw) -}}{{ fail "cellProbe must be a map" }}{{- end -}}
{{- $block = $raw -}}
{{- end -}}
{{- end -}}
{{- $port := int64 0 -}}
{{- if hasKey $block "port" -}}
{{- $raw := get $block "port" -}}
{{- if not (kindIs "invalid" $raw) -}}
{{- if not (and (has (kindOf $raw) (list "int" "int64" "float64")) (regexMatch "^(0|[1-9][0-9]*)$" (toString $raw))) -}}
{{- fail "cellProbe.port must be a whole number from 0 to 65535, except 7777" -}}
{{- end -}}
{{- $port = int64 $raw -}}
{{- if or (lt $port 0) (gt $port 65535) (eq $port 7777) -}}
{{- fail "cellProbe.port must be a whole number from 0 to 65535, except 7777" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and (ne $port 0) (hasKey .Values.podLabels "loom.clickhouse.com/cell-probe") -}}
{{- fail "podLabels cannot set loom.clickhouse.com/cell-probe beside cellProbe.port" -}}
{{- end -}}
{{- printf "%d" $port -}}
{{- end -}}

{{- /* Chart-owned settings, as env names.
A JSON array: `include "loom.guardedNames" . | fromJsonArray`. */}}
{{- define "loom.guardedNames" -}}
["LOOM_EMBEDDING_PROVIDER", "LOOM_EMBEDDING_MODEL", "LOOM_EMBEDDING_DIM", "LOOM_EMBEDDING_BASE_URL", "LOOM_EMBEDDING_SEND_DIMENSIONS", "LOOM_JWT_SECRET", "LOOM_JWT_SECRET_PREVIOUS", "LOOM_CELL_PROBE_PORT"]
{{- end -}}

{{- /* "true" when cache.cloneMirrors is false. A release upgraded with --reuse-values
from a chart without the value has none, and clones as before. */}}
{{- define "loom.webClonesNoMirror" -}}
{{- if and (hasKey .Values.cache "cloneMirrors") (not .Values.cache.cloneMirrors) }}true{{ end }}
{{- end }}

{{- /* The compiler-tier switches, as env names: the chart sets them "false" on the web
pods that can lead the workers (loom.container). Mirrors COMPILER_TIER_SWITCHES in
server/observability/problems.py; scripts/gates/helm_compiler_tiers.py fails when the
two differ. A JSON array. */}}
{{- define "loom.compilerTierNames" -}}
["LOOM_CODE_SCIP_DELTA_ENABLED", "LOOM_CODE_SCIP_TS_DELTA_ENABLED", "LOOM_CODE_SCIP_PY_DELTA_ENABLED", "LOOM_CODE_SCIP_GO_DELTA_ENABLED", "LOOM_CODE_SCIP_FULL_ENABLED"]
{{- end -}}

{{- /* Where a setting the chart guards is set instead: the root secret and its previous
value through secrets.* (or the existingSecret, which then holds them, unchecked by the
chart), the embedding space through embedding.*. Takes (dict "key" <env or
settings-file name> "root" $). */}}
{{- define "loom.guardedThrough" -}}
{{- $key := upper .key | trimPrefix "LOOM_" -}}
{{- $values := dict "JWT_SECRET" "secrets.jwtSecret" "JWT_SECRET_PREVIOUS" "secrets.jwtSecretPrevious" -}}
{{- if eq $key "CELL_PROBE_PORT" -}}cellProbe.port
{{- else if not (hasKey $values $key) -}}embedding.*, which the chart guards
{{- else if include "loom.existingSecret" .root -}}the Secret {{ include "loom.existingSecret" .root }} (secrets.existingSecret)
{{- else -}}{{ get $values $key }}, which the chart guards
{{- end -}}
{{- end -}}

{{- /* The OTel service.name of the release's pods: otelServiceName, or
<fullname>.<release namespace> so two releases of one name in two namespaces differ.
Prometheus's OTLP receiver turns it into the job loom/<name>. */}}
{{- define "loom.otelServiceName" -}}
{{- .Values.otelServiceName | default (printf "%s.%s" (include "loom.fullname" .) .Release.Namespace) -}}
{{- end -}}

{{/* The env every Loom process of the release shares. It is written into each
pod template rather than a ConfigMap, so a pod of the previous ReplicaSet that
restarts mid-rollout keeps its own config instead of booting with the new one. */}}
{{- define "loom.config" -}}
{{- $dev := .Values.devClickhouse.enabled -}}
{{- $guarded := include "loom.guardedNames" . | fromJsonArray -}}
{{- $settingsFile := dict -}}
{{- $_ := include "loom.settingsFileMap" (list . $settingsFile) -}}
{{- range $k, $_ := .Values.env }}
{{- if has $k $guarded }}
{{- fail (printf "set %s through %s, not env" $k (include "loom.guardedThrough" (dict "key" $k "root" $))) }}
{{- end }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if has .name $guarded }}
{{- fail (printf "set %s through %s, not extraEnv" .name (include "loom.guardedThrough" (dict "key" .name "root" $))) }}
{{- end }}
{{- end }}
{{- range $guarded }}
{{- if hasKey $.Values.secrets.extra . }}
{{- fail (printf "set %s through %s, not secrets.extra" . (include "loom.guardedThrough" (dict "key" . "root" $))) }}
{{- end }}
{{- end }}
{{- /* secrets.extra reaches a pod only through envFrom, which the web pods' "false"
overrides. Refused rather than skipped, since with existingSecret no Secret carries it
and a skip would leave the tier on; refused with workers.enabled too, so the values
file stays valid when it is switched off. */}}
{{- range include "loom.compilerTierNames" . | fromJsonArray }}
{{- if hasKey $.Values.secrets.extra . }}
{{- fail (printf "set %s through env, not secrets.extra" .) }}
{{- end }}
{{- end }}
{{- /* The analytics export's name key reaches the export pod only. */}}
{{- $nameKey := "LOOM_ANALYTICS_EXPORT_NAME_KEY" }}
{{- $nameKeyRefused := printf "set %s through analyticsExport.nameKeySecret, which only the export pod reads, not env, extraEnv, secrets.extra, settingsFile or settingsFileWithPostgres" $nameKey }}
{{- if or (hasKey .Values.env $nameKey) (hasKey .Values.secrets.extra $nameKey) (hasKey $settingsFile "analytics_export_name_key") }}
{{- fail $nameKeyRefused }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if eq .name $nameKey }}
{{- fail $nameKeyRefused }}
{{- end }}
{{- end }}
{{- $pg := include "loom.postgres" . | fromYaml }}
{{- if $pg.host }}
{{- /* The names the postgres block renders: set twice, one would silently win. */}}
{{- $pgNames := list "LOOM_STORAGE_AUTHORITY" "LOOM_PG_DSN" "LOOM_PG_DURABILITY" "PGPASSWORD" }}
{{- $pgNames = concat $pgNames (include "loom.pgSizeNames" . | fromJsonArray) }}
{{- range $pgNames }}
{{- if hasKey $.Values.env . }}{{ fail (printf "set %s through postgres.*, not env, beside postgres.host" .) }}{{ end }}
{{- if hasKey $.Values.secrets.extra . }}{{ fail (printf "set %s through postgres.*, not secrets.extra, beside postgres.host" .) }}{{ end }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if has .name $pgNames }}{{ fail (printf "set %s through postgres.*, not extraEnv, beside postgres.host" .name) }}{{ end }}
{{- end }}
{{- range $k, $_ := $settingsFile }}
{{- if has (printf "LOOM_%s" (upper $k)) $pgNames }}{{ fail (printf "set %s through postgres.*, not settingsFile or settingsFileWithPostgres, beside postgres.host" $k) }}{{ end }}
{{- end }}
{{- end }}
{{- if $pg.connectionBudget }}
{{- /* What decides how many processes a pod runs: the budget counts the chart's values,
and an extraEnv entry, appended after the chart's own, would win over them. */}}
{{- $shape := list "LOOM_WEB_WORKERS" "LOOM_BACKGROUND_WORKERS" "LOOM_WORKERS_PROCESS" }}
{{- $through := "webWorkers and workers.enabled" }}
{{- range $shape }}
{{- if hasKey $.Values.env . }}{{ fail (printf "set %s through %s, not env, while postgres.connectionBudget is set" . $through) }}{{ end }}
{{- if hasKey $.Values.secrets.extra . }}{{ fail (printf "set %s through %s, not secrets.extra, while postgres.connectionBudget is set" . $through) }}{{ end }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if has .name $shape }}{{ fail (printf "set %s through %s, not extraEnv, while postgres.connectionBudget is set" .name $through) }}{{ end }}
{{- end }}
{{- range $k, $_ := $settingsFile }}
{{- if has (printf "LOOM_%s" (upper $k)) $shape }}{{ fail (printf "set %s through %s, not settingsFile or settingsFileWithPostgres, while postgres.connectionBudget is set" $k $through) }}{{ end }}
{{- end }}
{{- end }}
{{- /* cache.cloneMirrors false renders the mirror switches on the web pods only
(loom.container). env, secrets.extra, settingsFile and extraEnv all reach the workers pods
too, and an extraEnv entry, appended last, would also win over the web pods' entries. */}}
{{- if include "loom.webClonesNoMirror" . }}
{{- if not .Values.workers.enabled }}
{{- fail "cache.cloneMirrors false needs workers.enabled: without workers pods no pod clones the git mirrors" }}
{{- end }}
{{- $mirrorNames := list "LOOM_CODE_MIRROR_WARMUP" "LOOM_CODE_HISTORY_CLONE_ON_READ" }}
{{- range $mirrorNames }}
{{- if hasKey $.Values.env . }}{{ fail (printf "set %s through cache.cloneMirrors, not env" .) }}{{ end }}
{{- if hasKey $.Values.secrets.extra . }}{{ fail (printf "set %s through cache.cloneMirrors, not secrets.extra" .) }}{{ end }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if has .name $mirrorNames }}{{ fail (printf "set %s through cache.cloneMirrors, not extraEnv" .name) }}{{ end }}
{{- end }}
{{- range $k, $_ := $settingsFile }}
{{- if has (printf "LOOM_%s" (upper $k)) $mirrorNames }}{{ fail (printf "set %s through cache.cloneMirrors, not settingsFile or settingsFileWithPostgres" $k) }}{{ end }}
{{- end }}
{{- end }}
{{- /* The OTel service name, which gives the Prometheus job the alert rules select
(prometheusrule.yaml): set anywhere else, the pods would export under another job. */}}
{{- $otelName := "LOOM_OTEL_SERVICE_NAME" }}
{{- if hasKey .Values.env $otelName }}{{ fail (printf "set %s through otelServiceName, not env" $otelName) }}{{ end }}
{{- if hasKey .Values.secrets.extra $otelName }}{{ fail (printf "set %s through otelServiceName, not secrets.extra" $otelName) }}{{ end }}
{{- range .Values.extraEnv }}
{{- if eq .name $otelName }}{{ fail (printf "set %s through otelServiceName, not extraEnv" $otelName) }}{{ end }}
{{- end }}
{{- if hasKey $settingsFile "otel_service_name" }}
{{- fail "set otel_service_name through otelServiceName, not settingsFile or settingsFileWithPostgres" }}
{{- end }}
{{- /* The names the tls block renders (loom.tlsEnv), with the mount and the HTTPS probes
they need: set anywhere else, the probes would still use HTTP. */}}
{{- $_ := include "loom.tls" . }}
{{- $tlsNames := list "LOOM_TLS_CERT_FILE" "LOOM_TLS_KEY_FILE" "LOOM_TLS_MIN_VERSION" }}
{{- range $tlsNames }}
{{- if hasKey $.Values.env . }}{{ fail (printf "set %s through tls.*, not env" .) }}{{ end }}
{{- if hasKey $.Values.secrets.extra . }}{{ fail (printf "set %s through tls.*, not secrets.extra" .) }}{{ end }}
{{- end }}
{{- range .Values.extraEnv }}
{{- if has .name $tlsNames }}{{ fail (printf "set %s through tls.*, not extraEnv" .name) }}{{ end }}
{{- end }}
{{- range $k, $_ := $settingsFile }}
{{- if has (printf "LOOM_%s" (upper $k)) $tlsNames }}{{ fail (printf "set %s through tls.*, not settingsFile or settingsFileWithPostgres" $k) }}{{ end }}
{{- end }}
LOOM_DEPLOYMENT: "1"
LOOM_OTEL_SERVICE_NAME: {{ include "loom.otelServiceName" . | quote }}
LOOM_CELL_PROBE_PORT: {{ include "loom.cellProbePort" . | quote }}
LOOM_PUBLIC_BASE_URL: {{ required "publicBaseUrl is required" .Values.publicBaseUrl | quote }}
{{- if not (hasKey .Values.env "LOOM_OAUTH_ISSUER") }}
LOOM_OAUTH_ISSUER: {{ .Values.publicBaseUrl | quote }}
{{- end }}
{{- if .Values.workers.cache }}
{{- fail "workers.cache is replaced by workers.claim (storageClassName, size): the workers keep their cache on a claim per pod. --reuse-values keeps it: upgrade with --reset-then-reuse-values --set workers.cache=null" }}
{{- end }}
{{- if and .Values.ingress.enabled (eq (toString .Values.trustedProxies) "127.0.0.1") }}
{{- fail "ingress.enabled needs trustedProxies: the ingress controller's or balancer's source range, or every client shares one sign-in limit" }}
{{- end }}
LOOM_TRUSTED_PROXIES: {{ .Values.trustedProxies | quote }}
{{- with dig "suffix" "" (.Values.orgHost | default dict) }}
{{- /* Set anywhere else too, the later value would win over the ingress's wildcard rule. */}}
{{- $name := "LOOM_ORG_HOST_SUFFIX" }}
{{- $elsewhere := or (hasKey $.Values.env $name) (hasKey $.Values.secrets.extra $name) }}
{{- range $.Values.extraEnv }}
{{- if eq .name $name }}{{ $elsewhere = true }}{{ end }}
{{- end }}
{{- range $k, $_ := $settingsFile }}
{{- if eq (printf "LOOM_%s" (upper $k)) $name }}{{ $elsewhere = true }}{{ end }}
{{- end }}
{{- if $elsewhere }}
{{- fail "set LOOM_ORG_HOST_SUFFIX through orgHost.suffix alone" }}
{{- end }}
LOOM_ORG_HOST_SUFFIX: {{ . | quote }}
{{- end }}
LOOM_CH_HOST: {{ include "loom.chHost" . | quote }}
LOOM_CH_PORT: {{ ternary 8123 .Values.clickhouse.port $dev | quote }}
LOOM_CH_SECURE: {{ ternary false .Values.clickhouse.secure $dev | quote }}
LOOM_CH_USER: {{ ternary "loom" .Values.clickhouse.user $dev | quote }}
LOOM_CH_CLUSTER: {{ .Values.clickhouse.cluster | quote }}
{{- with .Values.clickhouse.readerUser }}
LOOM_CH_READER_USER: {{ . | quote }}
{{- end }}
LOOM_SHUTDOWN_READY_DELAY_S: {{ .Values.shutdown.readyDelaySeconds | quote }}
LOOM_GRACEFUL_SHUTDOWN_S: {{ .Values.shutdown.gracefulSeconds | quote }}
LOOM_KEEP_ALIVE_S: {{ .Values.keepAliveSeconds | quote }}
{{- if $pg.host }}
# The Postgres memory authority (postgres.*). The DSN holds no password: the driver
# reads PGPASSWORD (loom.pgEnv), and verify-full checks the server against the CA.
LOOM_STORAGE_AUTHORITY: postgres
LOOM_PG_DSN: {{ printf "postgres://%s@%s:%v/%s?sslmode=verify-full&sslrootcert=/etc/loom/pg-ca/%s" $pg.user $pg.host (int $pg.port) $pg.database $pg.caSecret.key | quote }}
LOOM_PG_DURABILITY: {{ $pg.durability | quote }}
# The connection sizes the budget counts (loom.pgFigures); a workers pod runs the
# workers.pg* values instead (loom.container).
{{- $sizes := include "loom.pgSizes" . | fromYaml }}
LOOM_PG_POOL_MAX_SIZE: {{ $sizes.poolMaxSize | quote }}
LOOM_PG_DEDICATED_MAX_SESSIONS: {{ $sizes.dedicatedMax | quote }}
LOOM_PG_DEDICATED_LONG_MAX_SESSIONS: {{ $sizes.dedicatedLongMax | quote }}
LOOM_WORKERS_CHILD_PG_POOL_MAX_SIZE: {{ $sizes.pgPoolMaxSize | quote }}
LOOM_WORKERS_CHILD_PG_DEDICATED_MAX_SESSIONS: {{ $sizes.pgDedicatedMax | quote }}
LOOM_WORKERS_CHILD_PG_DEDICATED_LONG_MAX_SESSIONS: {{ $sizes.pgDedicatedLongMax | quote }}
{{- end }}
{{- $ownUrl := hasKey .Values.env "LOOM_DOCUMENT_EXTRACTOR_URL" }}
{{- range .Values.extraEnv }}{{ if eq .name "LOOM_DOCUMENT_EXTRACTOR_URL" }}{{ $ownUrl = true }}{{ end }}{{ end }}
{{- if and .Values.extractor.enabled (not $ownUrl) }}
# The release's extractor (extractor.yaml); its token is in the release Secret.
LOOM_DOCUMENT_EXTRACTOR_URL: {{ printf "http://%s:8790" (include "loom.extractorName" .) | quote }}
{{- end }}
{{- $ownAssistant := hasKey .Values.env "LOOM_ASSISTANT_ENABLED" }}
{{- range .Values.extraEnv }}{{ if eq .name "LOOM_ASSISTANT_ENABLED" }}{{ $ownAssistant = true }}{{ end }}{{ end }}
{{- if not $ownAssistant }}
LOOM_ASSISTANT_ENABLED: {{ dig "nativeEnabled" false (.Values.assistant | default dict) | quote }}
{{- end }}
# The web processes' shared files: serve.sh makes $XDG_RUNTIME_DIR/loom, 0700
# and owned by the pod's user (an emptyDir itself is neither).
XDG_RUNTIME_DIR: /run/user
LOOM_CODE_SANDBOX_REQUIRED: {{ .Values.sandbox.required | quote }}
{{- if not (hasKey .Values.env "LOOM_CODE_SCIP_WORK_DIR") }}
# The C++ index and delta (GBs for a large tree) on the cache volume, not /tmp.
LOOM_CODE_SCIP_WORK_DIR: /app/var/scip-work
{{- end }}
{{- if not (hasKey .Values.env "LOOM_INSTANCE_TRANSFER_WORK_DIR") }}
# An instance transfer's bundle, twice (its files and their tar), on the cache volume.
LOOM_INSTANCE_TRANSFER_WORK_DIR: /app/var/transfer-work
{{- end }}
{{- with .Values.webWorkers }}
LOOM_WEB_WORKERS: {{ . | quote }}
{{- end }}
{{- with .Values.embedding.provider }}
LOOM_EMBEDDING_PROVIDER: {{ . | quote }}
{{- end }}
LOOM_EMBEDDING_MODEL: {{ .Values.embedding.model | quote }}
LOOM_EMBEDDING_DIM: {{ .Values.embedding.dim | quote }}
{{- with .Values.embedding.baseUrl }}
LOOM_EMBEDDING_BASE_URL: {{ . | quote }}
{{- end }}
LOOM_EMBEDDING_SEND_DIMENSIONS: {{ .Values.embedding.sendDimensions | quote }}
{{- with .Values.llm.provider }}
LOOM_LLM_PROVIDER: {{ . | quote }}
{{- end }}
{{- with .Values.llm.model }}
LOOM_LLM_MODEL: {{ . | quote }}
{{- end }}
{{- range $k, $v := .Values.env }}
{{ $k }}: {{ $v | toString | quote }}
{{- end }}
{{- end }}

{{/* The postgres block, checked: "" host for the ClickHouse authority. A release
upgraded with --reuse-values from a chart without the block has none. */}}
{{- define "loom.postgres" -}}
{{- $pg := .Values.postgres | default dict -}}
{{- if $pg.host -}}
{{- if not (dig "passwordSecret" "name" "" $pg) }}{{ fail "postgres.host needs postgres.passwordSecret.name: the Secret holding the role's password" }}{{ end -}}
{{- if not (dig "caSecret" "name" "" $pg) }}{{ fail "postgres.host needs postgres.caSecret.name: the CA bundle verify-full checks the server's certificate against" }}{{ end -}}
{{- range $field := list "host" "database" "user" }}
{{- if not (and (kindIs "string" (get $pg $field)) (regexMatch "^[A-Za-z0-9._-]+$" (toString (get $pg $field)))) }}{{ fail (printf "postgres.%s goes into the DSN as written: a quoted string of letters, digits, '.', '_' and '-'" $field) }}{{ end }}
{{- end -}}
{{- range $secret := list "passwordSecret" "caSecret" }}
{{- $key := toString (dig $secret "key" "" $pg) }}
{{- if not (and (regexMatch "^[A-Za-z0-9._-]+$" $key) (ne $key ".") (not (hasPrefix ".." $key))) }}{{ fail (printf "postgres.%s.key must be a Secret key: letters, digits, '.', '_' and '-', not '.' or starting '..'" $secret) }}{{ end }}
{{- end -}}
{{- if not (and (regexMatch "^[1-9][0-9]{0,4}$" (toString $pg.port)) (le (int $pg.port) 65535)) }}{{ fail "postgres.port must be a port number, 1 to 65535" }}{{ end -}}
{{- end -}}
{{- toYaml $pg -}}
{{- end }}

{{/* The Postgres connection sizes loom.config renders beside postgres.host, as a JSON
array of env names. */}}
{{- define "loom.pgSizeNames" -}}
["LOOM_PG_POOL_MAX_SIZE", "LOOM_PG_DEDICATED_MAX_SESSIONS", "LOOM_PG_DEDICATED_LONG_MAX_SESSIONS", "LOOM_WORKERS_CHILD_PG_POOL_MAX_SIZE", "LOOM_WORKERS_CHILD_PG_DEDICATED_MAX_SESSIONS", "LOOM_WORKERS_CHILD_PG_DEDICATED_LONG_MAX_SESSIONS"]
{{- end -}}

{{/* The Postgres connection sizes and the operator reserve, each at values.yaml's
default when unset: a release upgraded with --reuse-values from a chart without them
has none. */}}
{{- define "loom.pgSizes" -}}
{{- $pg := .Values.postgres | default dict -}}
{{- $w := .Values.workers | default dict -}}
poolMaxSize: {{ dig "poolMaxSize" 4 $pg }}
dedicatedMax: {{ dig "dedicatedMax" 3 $pg }}
dedicatedLongMax: {{ dig "dedicatedLongMax" 1 $pg }}
operatorReserve: {{ dig "operatorReserve" 16 $pg }}
pgPoolMaxSize: {{ dig "pgPoolMaxSize" 8 $w }}
pgDedicatedMax: {{ dig "pgDedicatedMax" 2 $w }}
pgDedicatedLongMax: {{ dig "pgDedicatedLongMax" 2 $w }}
{{- end }}

{{/* The Postgres connections the release's pods can open, from its values
(docs/operations/postgres.md#connection-budget). One process opens at most its pool, its
two session caps and one retirement proof session, and a web process 3 more: 2 for the
pool's tenant reserve and 1 for its session-protection proofs (server/core/pg.py
RESERVED_CONNECTIONS, LATCH_PROOF_CONNECTIONS). A web pod runs webWorkers processes
(8 when the image sizes them itself: web_workers.MAX_WORKERS, which
scripts/gates/helm_postgres.py pins), and with workers.enabled false one web pod also
runs the workers child. `web` and `workers` are each Deployment's figure with one
ReplicaSet running, `webPod` and `workersPod` one pod's, `jobs` the chart's Job pods (a
hook at a time, and the analytics export), all at the web values without those 3, which
only a process serving requests opens. Only the lease holder
runs the child, so `webPod` leaves it out and `web` counts it once (`child`). `pods` is
the web pods `web` counts. Beside
postgres.host the sizes are rendered, so they are refused below the floors boot
refuses (server/settings/catalog.py), which the figures would otherwise miscount. */}}
{{- define "loom.pgFigures" -}}
{{- $s := include "loom.pgSizes" . | fromYaml -}}
{{- $w := .Values.workers | default dict -}}
{{- if dig "host" "" (.Values.postgres | default dict) -}}
{{- range $name, $v := dict "postgres.poolMaxSize" $s.poolMaxSize "workers.pgPoolMaxSize" $s.pgPoolMaxSize }}
{{- if lt (int $v) 2 }}{{ fail (printf "%s must be at least 2: one request holds two pooled connections at once" $name) }}{{ end }}
{{- end }}
{{- range $name, $v := dict "postgres.dedicatedMax" $s.dedicatedMax "postgres.dedicatedLongMax" $s.dedicatedLongMax "workers.pgDedicatedMax" $s.pgDedicatedMax "workers.pgDedicatedLongMax" $s.pgDedicatedLongMax }}
{{- if lt (int $v) 1 }}{{ fail (printf "%s must be at least 1" $name) }}{{ end }}
{{- end }}
{{- end -}}
{{- $job := add (int $s.poolMaxSize) (int $s.dedicatedMax) (int $s.dedicatedLongMax) 1 -}}
{{- $web := add $job 3 -}}
{{- $worker := add (int $s.pgPoolMaxSize) (int $s.pgDedicatedMax) (int $s.pgDedicatedLongMax) 1 -}}
{{- $processes := int (.Values.webWorkers | default 8) -}}
{{- $pods := int (ternary .Values.autoscaling.maxReplicas .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- $child := ternary 0 $worker $w.enabled -}}
web: {{ add (mul $pods $processes $web) $child }}
pods: {{ $pods }}
child: {{ $child }}
workers: {{ ternary (mul (int $w.replicaCount) $worker) 0 $w.enabled }}
webPod: {{ mul $processes $web }}
workersPod: {{ $worker }}
jobs: {{ mul (ternary 2 1 .Values.analyticsExport.enabled) $job }}
{{- end }}

{{/* The most web pods, old and new, a rollout of `pods` holds (dict "root" . "pods" N)
while minReadySeconds is their grace period (docs/operations/postgres.md#connection-budget).
*/}}
{{- define "loom.pgRolloutPods" -}}
{{- $root := .root -}}
{{- $pods := int .pods -}}
{{- $surge := $pods -}}
{{- $unavailable := 0 -}}
{{- if not (include "loom.publishing" $root) -}}
{{- $r := $root.Values.strategy.rollingUpdate | default dict -}}
{{- /* An unset value is Kubernetes' default, 25%. */ -}}
{{- $surge = include "loom.rollingPods" (dict "value" (dig "maxSurge" "25%" $r) "pods" $pods "up" true) | int -}}
{{- $unavailable = include "loom.rollingPods" (dict "value" (dig "maxUnavailable" "25%" $r) "pods" $pods "up" false) | int -}}
{{- /* Kubernetes lets one pod be unavailable when both resolve to 0. */ -}}
{{- if and (eq $surge 0) (eq $unavailable 0) }}{{ $unavailable = 1 }}{{ end -}}
{{- end -}}
{{- add $pods (min $pods (add (mul 2 $surge) $unavailable)) -}}
{{- end }}

{{/* A maxSurge (`up`, rounded up) or maxUnavailable (rounded down) of `pods`, as pods. */}}
{{- define "loom.rollingPods" -}}
{{- $v := toString .value -}}
{{- if hasSuffix "%" $v -}}
{{- $share := mul (trimSuffix "%" $v | atoi) (int .pods) -}}
{{- ternary (div (add $share 99) 100) (div $share 100) .up -}}
{{- else -}}
{{- atoi $v -}}
{{- end -}}
{{- end }}

{{/* What the running release's pods can open: the figures its Deployments recorded
(`old`), plus the pods outside their current ReplicaSet or terminating (`extra`); an
ended pod holds none. The workers StatefulSet surges no pod, so its pods are never
extra: its peak is per ordinal, over `keep` ordinals, and `leftover` sums those past
`keep` (docs/operations/postgres.md#connection-budget). The `web*` values are the live web
Deployment's: its figure, the pods and pod figure it records ("" when none), its replicas
and its pods' grace period. */}}
{{- define "loom.pgLive" -}}
{{- $ns := .Release.Namespace -}}
{{- $full := include "loom.fullname" . -}}
{{- $old := 0 -}}
{{- $extra := 0 -}}
{{- $bare := "" -}}
{{- $seen := false -}}
{{- $current := dict -}}
{{- $web := dict -}}
{{- $sets := dig "items" (list) (lookup "apps/v1" "ReplicaSet" $ns "" | default dict) -}}
{{- range $component, $name := dict "web" $full "workers" (printf "%s-workers" $full) }}
{{- $live := lookup "apps/v1" "Deployment" $ns $name | default dict }}
{{- if $live }}
{{- $seen = true }}
{{- $figure := dig "metadata" "annotations" "loom.clickhouse.com/pg-connections" "" $live }}
{{- if $figure }}{{ $old = add $old (int $figure) }}{{ else }}{{ $bare = printf "Deployment %s" $name }}{{ end }}
{{- if eq $component "web" }}
{{- $web = $live }}
{{- end }}
{{- $revision := dig "metadata" "annotations" "deployment.kubernetes.io/revision" "" $live }}
{{- range $sets }}
{{- $owner := first (dig "metadata" "ownerReferences" (list dict) .) }}
{{- if and (eq (dig "name" "" $owner) $name) (eq (dig "metadata" "annotations" "deployment.kubernetes.io/revision" "-" .) $revision) }}
{{- $_ := set $current $component (dig "metadata" "labels" "pod-template-hash" "" .) }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- $sts := include "loom.suffixed" (dict "root" . "suffix" "workers" "max" 52) -}}
{{- $set := lookup "apps/v1" "StatefulSet" $ns $sts | default dict -}}
{{- $stsReplicas := int (dig "spec" "replicas" 0 $set) -}}
{{- $stsPod := 0 -}}
{{- $leftover := 0 -}}
{{- if $set }}
{{- $seen = true }}
{{- $figure := dig "spec" "template" "metadata" "annotations" "loom.clickhouse.com/pg-connections" "" $set }}
{{- if $figure }}{{ $stsPod = int $figure }}{{ else }}{{ $bare = printf "StatefulSet %s" $sts }}{{ end }}
{{- end -}}
{{- $keep := max $stsReplicas (ternary (int .Values.workers.replicaCount) 0 .Values.workers.enabled) -}}
{{- range dig "items" (list) (lookup "v1" "Pod" $ns "" | default dict) }}
{{- $labels := dig "metadata" "labels" dict . }}
{{- $component := dig "app.kubernetes.io/component" "" $labels }}
{{- $ended := has (dig "status" "phase" "" .) (list "Succeeded" "Failed") }}
{{- if and (not $ended) (eq (dig "app.kubernetes.io/instance" "" $labels) $.Release.Name) (has $component (list "web" "workers")) }}
{{- $figure := dig "metadata" "annotations" "loom.clickhouse.com/pg-connections" "" . }}
{{- $hash := dig "pod-template-hash" "" $labels }}
{{- $ordinal := trimPrefix (printf "%s-" $sts) .metadata.name }}
{{- if and (eq $component "workers") (not $hash) (regexMatch "^[0-9]+$" $ordinal) }}
{{- if $figure }}{{ $stsPod = max $stsPod (int $figure) }}{{ else }}{{ $bare = printf "Pod %s" .metadata.name }}{{ end }}
{{- if ge (atoi $ordinal) (int $keep) }}{{ $leftover = add $leftover (int $figure) }}{{ end }}
{{- else if and $hash (or (dig "metadata" "deletionTimestamp" "" .) (ne $hash (get $current $component | default "-"))) }}
{{- if $figure }}{{ $extra = add $extra (int $figure) }}{{ else }}{{ $bare = printf "Pod %s" .metadata.name }}{{ end }}
{{- end }}
{{- end }}
{{- end }}
old: {{ $old }}
extra: {{ $extra }}
leftover: {{ $leftover }}
stsSeen: {{ not (empty $set) }}
stsPod: {{ $stsPod }}
keep: {{ $keep }}
bare: {{ $bare | quote }}
seen: {{ $seen }}
webFigure: {{ dig "metadata" "annotations" "loom.clickhouse.com/pg-connections" "0" $web | int }}
webPods: {{ dig "metadata" "annotations" "loom.clickhouse.com/pg-pods" "" $web | quote }}
webPod: {{ dig "spec" "template" "metadata" "annotations" "loom.clickhouse.com/pg-connections" "" $web | quote }}
webReplicas: {{ dig "spec" "replicas" 0 $web | int }}
webGrace: {{ dig "spec" "template" "spec" "terminationGracePeriodSeconds" 0 $web | int }}
{{- end }}

{{/* With postgres.connectionBudget set, refuse values the cell's Postgres cannot hold,
through the next rollout and through this one
(docs/operations/postgres.md#connection-budget). */}}
{{- define "loom.pgBudget" -}}
{{- $pg := .Values.postgres | default dict -}}
{{- with $pg.connectionBudget -}}
{{- $budget := int . -}}
{{- if not $pg.host }}{{ fail "postgres.connectionBudget needs postgres.host: without it the chart renders none of the sizes it counts" }}{{ end -}}
{{- if not $.Values.webWorkers }}{{ fail "postgres.connectionBudget needs webWorkers set: the image otherwise sizes each pod's processes itself" }}{{ end -}}
{{- $f := include "loom.pgFigures" $ | fromYaml -}}
{{- $web := int $f.web -}}
{{- $webPod := int $f.webPod -}}
{{- $child := int $f.child -}}
{{- /* A rollout runs two leaders, each with its workers child. */ -}}
{{- $rolloutPods := include "loom.pgRolloutPods" (dict "root" $ "pods" $f.pods) | int -}}
{{- $rollout := add (mul $rolloutPods $webPod) (mul 2 $child) -}}
{{- $workers := int $f.workers -}}
{{- $reserve := int (include "loom.pgSizes" $ | fromYaml).operatorReserve -}}
{{- $fixed := add (int $f.jobs) $reserve -}}
{{- $rest := printf "jobs %d + operator %d" (int $f.jobs) $reserve -}}
{{- $next := add $rollout $workers $fixed -}}
{{- if gt $next $budget }}{{ fail (printf "postgres.connectionBudget %d is below %d: web %d through a rollout + workers %d + %s: docs/operations/postgres.md#connection-budget" $budget $next $rollout $workers $rest) }}{{ end -}}
{{- $live := include "loom.pgLive" $ | fromYaml -}}
{{- if $live.bare }}{{ fail (printf "%s records no Postgres connection figure: upgrade once with postgres.connectionBudget unset, then set it (docs/operations/postgres.md#connection-budget)" $live.bare) }}{{ end -}}
{{- $running := ternary (add (int $live.old) (int $live.extra) (int $live.leftover)) (int ($pg.previousConnections | default $web)) $live.seen -}}
{{- /* What the new web pods add to the running ones: every one of them, unless the running
pods are these values or the live Deployment records its pods. */ -}}
{{- $added := $web -}}
{{- if not $live.seen }}
{{- if not $pg.previousConnections }}{{ $added = sub $rollout $web }}{{ end }}
{{- else if and $live.webPods $live.webPod (le (int $live.webGrace) (int (include "loom.terminationGrace" $))) }}
{{- $oldPod := int $live.webPod }}
{{- $oldChild := sub (int $live.webFigure) (mul (int $live.webPods) $oldPod) }}
{{- /* An HPA takes a lowered maxReplicas at its next sync, and the new Deployment keeps the
live count until then. */}}
{{- $oldPods := max (int $live.webPods) (int $live.webReplicas) }}
{{- $newPods := ternary (max (int $f.pods) (int $live.webReplicas)) (int $f.pods) $.Values.autoscaling.enabled }}
{{- $rolloutPods := include "loom.pgRolloutPods" (dict "root" $ "pods" (max $oldPods $newPods)) | int }}
{{- $mixed := add (mul $rolloutPods (max $oldPod $webPod)) $oldChild $child }}
{{- $apart := add (mul $oldPods $oldPod) $oldChild (mul $newPods $webPod) $child }}
{{- $added = sub (min $mixed $apart) (int $live.webFigure) }}
{{- end -}}
{{- $peak := $workers -}}
{{- if $live.stsSeen }}
{{- $peak = mul (int $live.keep) (max (int $live.stsPod) (int $f.workersPod)) }}
{{- end -}}
{{- $during := add $running $added $peak $fixed -}}
{{- if gt $during $budget }}{{ fail (printf "postgres.connectionBudget %d is below %d during this rollout: the running pods' %d + the new web pods' %d + workers %d + %s: docs/operations/postgres.md#connection-budget" $budget $during $running $added (int $peak) $rest) }}{{ end -}}
{{- end -}}
{{- end }}

{{/* PGPASSWORD for a pod that connects to Postgres. */}}
{{- define "loom.pgEnv" -}}
{{- $pg := include "loom.postgres" . | fromYaml -}}
{{- if $pg.host -}}
- name: PGPASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $pg.passwordSecret.name | quote }}
      key: {{ $pg.passwordSecret.key | quote }}
{{- end -}}
{{- end }}

{{/* The CA bundle the DSN's sslrootcert names, as a volume and its mount. */}}
{{- define "loom.pgVolume" -}}
{{- $pg := include "loom.postgres" . | fromYaml -}}
{{- if $pg.host -}}
- name: pg-ca
  secret:
    secretName: {{ $pg.caSecret.name | quote }}
    items:
      - key: {{ $pg.caSecret.key | quote }}
        path: {{ $pg.caSecret.key | quote }}
{{- end -}}
{{- end }}

{{- define "loom.pgVolumeMount" -}}
{{- $pg := include "loom.postgres" . | fromYaml -}}
{{- if $pg.host -}}
- name: pg-ca
  mountPath: /etc/loom/pg-ca
  readOnly: true
{{- end -}}
{{- end }}

{{/* The tls block, checked: "" secretName serves plain HTTP. A release upgraded with
--reuse-values from a chart without the block has none, so minVersion has a default. */}}
{{- define "loom.tls" -}}
{{- $tls := deepCopy (.Values.tls | default dict) -}}
{{- if kindIs "invalid" $tls.minVersion }}{{ $_ := set $tls "minVersion" "1.2" }}{{ end -}}
{{- if $tls.secretName -}}
{{- if not (kindIs "string" $tls.secretName) }}{{ fail "tls.secretName must be the name of a kubernetes.io/tls Secret" }}{{ end -}}
{{- if not (has (toString $tls.minVersion) (list "1.2" "1.3")) }}{{ fail "tls.minVersion must be \"1.2\" or \"1.3\"" }}{{ end -}}
{{- $ingress := .Values.ingress | default dict -}}
{{- if and $ingress.enabled (eq (toString $ingress.className) "alb") -}}
{{- /* The controller also reads these from the Service, where they win over the Ingress's. */}}
{{- $service := dig "annotations" (dict) (.Values.service | default dict) -}}
{{- $annotations := mergeOverwrite (deepCopy ($ingress.annotations | default dict)) (deepCopy $service) -}}
{{- $alb := "set ingress.annotations.\"alb.ingress.kubernetes.io/%s\" to HTTPS beside tls.secretName (and not to another value in service.annotations), or the ALB sends plain HTTP to a port that answers HTTPS only" -}}
{{- if ne (toString (get $annotations "alb.ingress.kubernetes.io/backend-protocol")) "HTTPS" }}{{ fail (printf $alb "backend-protocol") }}{{ end -}}
{{- if and (hasKey $annotations "alb.ingress.kubernetes.io/healthcheck-protocol") (ne (toString (get $annotations "alb.ingress.kubernetes.io/healthcheck-protocol")) "HTTPS") }}{{ fail (printf $alb "healthcheck-protocol") }}{{ end -}}
{{- end -}}
{{- end -}}
{{- toYaml $tls -}}
{{- end }}

{{/* The settings that serve the mounted pair (loom.tlsVolumeMount) on the web port. */}}
{{- define "loom.tlsEnv" -}}
{{- $tls := include "loom.tls" . | fromYaml -}}
{{- if $tls.secretName -}}
- name: LOOM_TLS_CERT_FILE
  value: /etc/loom/tls/tls.crt
- name: LOOM_TLS_KEY_FILE
  value: /etc/loom/tls/tls.key
- name: LOOM_TLS_MIN_VERSION
  value: {{ toString $tls.minVersion | quote }}
{{- end -}}
{{- end }}

{{/* The certificate and key, readable by the pod's group (podSecurityContext.fsGroup)
only. Mounted whole, not by subPath, so the kubelet swaps in a renewed pair. */}}
{{- define "loom.tlsVolume" -}}
{{- $tls := include "loom.tls" . | fromYaml -}}
{{- if $tls.secretName -}}
- name: tls
  secret:
    secretName: {{ $tls.secretName | quote }}
    defaultMode: 0440
    items:
      - key: tls.crt
        path: tls.crt
      - key: tls.key
        path: tls.key
{{- end -}}
{{- end }}

{{- define "loom.tlsVolumeMount" -}}
{{- $tls := include "loom.tls" . | fromYaml -}}
{{- if $tls.secretName -}}
- name: tls
  mountPath: /etc/loom/tls
  readOnly: true
{{- end -}}
{{- end }}

{{/* Hash of the embedding space, which every pod must share and cannot roll.
The root secret is compared with the release's Secret instead (deployment.yaml),
so no digest of it is published on the Deployment. */}}
{{- define "loom.mustMatch" -}}
{{- $e := .Values.embedding -}}
{{- list $e.provider $e.model (toString $e.dim) $e.baseUrl (toString $e.sendDimensions) | join "\n" | sha256sum | trunc 32 }}
{{- end }}

{{/* mustMatchChange.publish is a token: an upgrade publishes when it differs from
the token the live pods carry, so a value kept by --reuse-values publishes
once. "true" when this upgrade publishes. */}}
{{- define "loom.publishing" -}}
{{- $token := toString (.Values.mustMatchChange.publish | default "") -}}
{{- if and $token (ne $token (include "loom.livePublished" .)) }}true{{ end -}}
{{- end }}

{{/* The token the live web pods carry ("" before any publish). */}}
{{- define "loom.livePublished" -}}
{{- $live := lookup "apps/v1" "Deployment" .Release.Namespace (include "loom.fullname" .) | default dict -}}
{{- dig "spec" "template" "metadata" "annotations" "loom.clickhouse.com/published" "" $live -}}
{{- end }}

{{/* The token the pods carry from now on: the new one, else the live one, so
an ordinary upgrade after a publish rolls nothing it does not change. None on
install, which publishes nothing (hooks run on upgrade only). */}}
{{- define "loom.publishedToken" -}}
{{- if not .Release.IsInstall -}}
{{- toString (.Values.mustMatchChange.publish | default "") | default (include "loom.livePublished" .) -}}
{{- end -}}
{{- end }}

{{/* Rolls the pods when a key of the chart's Secret changes. Keyed with the
root secret, so the pod template carries nothing to test a guess of any one
key against; a root change itself rolls through the publish token. */}}
{{- define "loom.secretChecksum" -}}
{{- $s := .Values.secrets -}}
{{- $keys := dict "ch" (ternary .Values.devClickhouse.password $s.clickhousePassword .Values.devClickhouse.enabled) "extra" $s.extra "previous" $s.jwtSecretPrevious "extractor" (ternary $s.extractorToken "" .Values.extractor.enabled) -}}
{{- printf "%s\n%s" $s.jwtSecret ($keys | toJson) | sha256sum -}}
{{- end }}

{{/* The pod's name labels its ledger rows. Every pod of the deployment shares
the `deploy:k8s:` family, so a new workers leader finds the previous leader's
passes and runs an overdue worker instead of restarting its interval. */}}
{{- define "loom.podEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: LOOM_INSTANCE_LABEL
  value: deploy:k8s:$(POD_NAME)
{{- end }}

{{- define "loom.volumeMounts" -}}
- name: tmp
  mountPath: /tmp
- name: runtime
  mountPath: /run/user
- name: cache
  mountPath: /app/var
- name: settings-file
  mountPath: /app/config
  readOnly: true
{{- with include "loom.pgVolumeMount" . }}
{{ . }}
{{- end }}
{{- with include "loom.tlsVolumeMount" . }}
{{ . }}
{{- end }}
{{- end }}

{{/* Fills the dict it is given, (list <root> <dict>), with the settings the settings file
holds: settingsFile, and with postgres.host set the keys of settingsFileWithPostgres that
settingsFile does not name. Every read of what the settings file names goes through it. The
dict is filled in place because a YAML round trip would turn a --set integer into a float.
*/}}
{{- define "loom.settingsFileMap" -}}
{{- $root := index . 0 -}}
{{- $file := index . 1 -}}
{{- range $k, $v := $root.Values.settingsFile | default dict -}}
{{- $_ := set $file $k $v -}}
{{- end -}}
{{- if ($root.Values.postgres | default dict).host -}}
{{- range $k, $v := $root.Values.settingsFileWithPostgres | default dict -}}
{{- if not (hasKey $file $k) }}{{ $_ := set $file $k $v }}{{ end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/* The settings file's `data`, for the release's ConfigMap and each hook Job's copy. */}}
{{- define "loom.settingsFileData" -}}
{{- $settings := dict -}}
{{- $_ := include "loom.settingsFileMap" (list . $settings) -}}
loom.yaml: |
  # yaml-language-server: $schema=https://raw.githubusercontent.com/ClickHouse/loom/main/schemas/loom-settings.schema.json
  {{- dict "version" 1 "settings" $settings | toYaml | nindent 2 }}
{{- end }}

{{/* A hash of the settings file, so a change to it rolls the pods. */}}
{{- define "loom.settingsFileChecksum" -}}
{{- $settings := dict -}}
{{- $_ := include "loom.settingsFileMap" (list . $settings) -}}
{{- $settings | toJson | sha256sum -}}
{{- end }}

{{/* A claim's name in its string form, "" when none is set. Helm gives
`--set cache.existingClaim=0` an int, and `not` on that reads 0 as absent, so a name
Kubernetes accepts is refused as missing. Read the string form instead. */}}
{{- define "loom.claimName" -}}
{{- if kindIs "invalid" . -}}
{{- else -}}
{{- toString . | trim -}}
{{- end -}}
{{- end -}}

{{/* The role's cache: the web Deployment's `cache`, or the workers' own — a claim per pod
from `workers.claim` unless `workers.claim.existingClaim` names a claim they mount. */}}
{{- define "loom.cacheFor" -}}
{{- if .workers -}}
{{- $claim := include "loom.claimName" .root.Values.workers.claim.existingClaim -}}
{{- if $claim -}}
{{- dict "volume" "existingClaim" "existingClaim" $claim | toYaml -}}
{{- else -}}
{{- dict "volume" "claimTemplate" | toYaml -}}
{{- end -}}
{{- else -}}
{{- /* `--set cache.volume=1` arrives as a number. Its string form reaches every comparison
       with a volume name, so the refusal at the end of `loom.volumes` names the setting. */ -}}
{{- $cache := deepCopy .root.Values.cache -}}
{{- $_ := set $cache "volume" (toString $cache.volume) -}}
{{- $cache | toYaml -}}
{{- end -}}
{{- end }}

{{/* The pod's volumes. A web pod takes its cache from `cache`. A workers pod's cache is
its StatefulSet's claim template, so it gets no volume here, unless it mounts a claim of
its own (`workers.claim.existingClaim`). */}}
{{- define "loom.volumes" -}}
{{- $workers := .workers -}}
{{- $cache := fromYaml (include "loom.cacheFor" (dict "root" .root "workers" $workers)) -}}
{{- with .root -}}
- name: tmp
  emptyDir:
    sizeLimit: {{ .Values.tmpSizeLimit }}
- name: runtime
  emptyDir:
    medium: Memory
    sizeLimit: 64Mi
{{- if and $workers (eq $cache.volume "claimTemplate") }}
{{- /* The StatefulSet's claim template supplies the workers' cache volume. */}}
{{- else }}
{{- if eq $cache.volume "ephemeral" }}
- name: cache
  ephemeral:
    volumeClaimTemplate:
      metadata:
        labels:
          {{- include "loom.selectorLabels" . | nindent 10 }}
      spec:
        accessModes: [ReadWriteOnce]
        {{- with $cache.ephemeral.storageClassName }}
        storageClassName: {{ . }}
        {{- end }}
        {{- with $cache.ephemeral.dataSourceRef }}
        dataSourceRef:
          {{- toYaml . | nindent 10 }}
        {{- end }}
        resources:
          requests:
            storage: {{ $cache.ephemeral.size }}
{{- else if eq $cache.volume "emptyDir" }}
- name: cache
  emptyDir:
    sizeLimit: {{ $cache.sizeLimit }}
{{- else if eq $cache.volume "existingClaim" }}
{{- $claim := include "loom.claimName" $cache.existingClaim }}
{{- if not $claim }}
{{- fail "cache.volume existingClaim needs cache.existingClaim (the PersistentVolumeClaim's name)" }}
{{- end }}
{{- /* A ReadWriteOnce claim is held by one pod: one workload, one replica. */}}
{{- $role := "server" }}
{{- $replicas := int .Values.replicaCount }}
{{- $knob := "replicaCount" }}
{{- if $workers }}
{{- $role = "workers" }}
{{- $replicas = int .Values.workers.replicaCount }}
{{- $knob = "workers.replicaCount" }}
{{- end }}
{{- if and (not $workers) .Values.autoscaling.enabled }}
{{- /* No HPA targets the workers pods. The server's HPA owns its count and
       each revision records the live replica count (at least minReplicas), so
       neither bound caps the pods that mount the claim. */}}
{{- fail "cache.volume existingClaim: autoscaling must stay off with an existing claim (docs/operations/kubernetes.md); set autoscaling.enabled false and replicaCount 1, or give each pod its own volume with cache.volume ephemeral" }}
{{- end }}
{{- if gt $replicas 1 }}
{{- fail (printf "cache.volume existingClaim: a ReadWriteOnce claim is held by one pod, but the %s workload can run %d (%s); run one replica, or give each pod its own volume with cache.volume ephemeral" $role $replicas $knob) }}
{{- end }}
{{- /* Both mounts read the name through `loom.claimName`, which trims it, so compare that
       form on both sides: the raw values can differ by surrounding whitespace while each
       role renders the one trimmed name, and a comparison of the raw values would let that
       pass and mount one ReadWriteOnce claim on both roles. As strings: Helm's eq refuses to
       compare an int against a string, so `--set cache.existingClaim=123` beside
       `--set-string workers.claim.existingClaim=123` would fail the render instead of
       naming the two claims. */}}
{{- $serverClaim := include "loom.claimName" .Values.cache.existingClaim }}
{{- $workersClaim := "" }}
{{- if $workers }}
{{- $workersClaim = include "loom.claimName" .Values.workers.claim.existingClaim }}
{{- end }}
{{- if and (eq (toString .Values.cache.volume) "existingClaim") $workersClaim $serverClaim (eq $serverClaim $workersClaim) }}
{{- fail (printf "cache.existingClaim %s: the server and the workers would mount the same claim; set workers.claim.existingClaim to a second claim, or drop it so each workers pod gets a claim of its own" $serverClaim) }}
{{- end }}
- name: cache
  persistentVolumeClaim:
    claimName: {{ $claim | quote }}
{{- else }}
{{- fail "cache.volume must be emptyDir, ephemeral or existingClaim" }}
{{- end }}
{{- end }}
- name: settings-file
  configMap:
    name: {{ include "loom.suffixed" (dict "root" . "suffix" "settings") }}
{{- with include "loom.pgVolume" . }}
{{ . }}
{{- end }}
{{- with include "loom.tlsVolume" . }}
{{ . }}
{{- end }}
{{- with .Values.extraVolumes }}
{{ toYaml . }}
{{- end }}
{{- end }}
{{- end }}

{{- define "loom.terminationGrace" -}}
{{- $s := .Values.shutdown -}}
{{- add (int $s.readyDelaySeconds) (int $s.gracefulSeconds) (int $s.drainSeconds) }}
{{- end }}

{{- define "loom.probes" -}}
{{- $scheme := ternary ", scheme: HTTPS" "" (not (empty (include "loom.tls" . | fromYaml).secretName)) -}}
startupProbe:
  httpGet: { path: /v1/health/ready, port: http{{ $scheme }} }
  periodSeconds: {{ .Values.probes.startup.periodSeconds }}
  failureThreshold: {{ .Values.probes.startup.failureThreshold }}
  timeoutSeconds: 3
livenessProbe:
  httpGet: { path: /v1/health/live, port: http{{ $scheme }} }
  periodSeconds: {{ .Values.probes.liveness.periodSeconds }}
  failureThreshold: {{ .Values.probes.liveness.failureThreshold }}
  timeoutSeconds: 3
readinessProbe:
  httpGet: { path: /v1/health/ready, port: http{{ $scheme }} }
  periodSeconds: {{ .Values.probes.readiness.periodSeconds }}
  failureThreshold: {{ .Values.probes.readiness.failureThreshold }}
  timeoutSeconds: 3
{{- end }}

{{/* The container's resources, with an ephemeral-storage request for the
pod's emptyDirs (/tmp, and a web pod's cache when it is one) unless one is set,
so the scheduler places the pod where they fit. Sizes in Gi only. */}}
{{- define "loom.resources" -}}
{{- $v := .root.Values -}}
{{- $cache := $v.cache -}}
{{- $r := deepCopy (.resources | default dict) -}}
{{- $req := $r.requests | default dict -}}
{{- $lim := $r.limits | default dict -}}
{{- if not (or (hasKey $req "ephemeral-storage") (hasKey $lim "ephemeral-storage")) -}}
{{- $sizes := list (toString $v.tmpSizeLimit) -}}
{{- if and (not .workers) (eq (toString $cache.volume) "emptyDir") }}{{ $sizes = append $sizes (toString $cache.sizeLimit) }}{{ end -}}
{{- $gi := 0 -}}
{{- range $sizes }}
{{- if not (regexMatch "^[0-9]+Gi$" .) }}{{ fail (printf "tmpSizeLimit and cache.sizeLimit are whole Gi (e.g. 20Gi), not %q: or set %s.requests.ephemeral-storage" . $.path) }}{{ end }}
{{- $gi = add $gi (atoi (trimSuffix "Gi" .)) }}
{{- end -}}
{{- $_ := set $req "ephemeral-storage" (printf "%dGi" (int $gi)) -}}
{{- $_ := set $r "requests" $req -}}
{{- end -}}
{{- toYaml $r -}}
{{- end }}

{{/* The container the web Deployment and the workers StatefulSet run; `serves` false
for the workers. */}}
{{- define "loom.container" -}}
{{- $serves := .serves -}}
{{- $ := .root -}}
- name: loom
  image: {{ include "loom.image" $ }}
  imagePullPolicy: {{ $.Values.image.pullPolicy }}
  ports:
    - name: http
      containerPort: 7777
      protocol: TCP
    {{- if ne (include "loom.cellProbePort" $) "0" }}
    - name: cell-probe
      containerPort: {{ include "loom.cellProbePort" $ }}
      protocol: TCP
    {{- end }}
  envFrom:
    - secretRef:
        name: {{ include "loom.secretName" $ | quote }}
    {{- with $.Values.envFrom }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  env:
    {{- $s := include "loom.pgSizes" $ | fromYaml }}
    {{- $workerSizes := dict "LOOM_PG_POOL_MAX_SIZE" $s.pgPoolMaxSize "LOOM_PG_DEDICATED_MAX_SESSIONS" $s.pgDedicatedMax "LOOM_PG_DEDICATED_LONG_MAX_SESSIONS" $s.pgDedicatedLongMax }}
    {{- range $k, $v := fromYaml (include "loom.config" $) }}
    {{- if or $serves (ne $k "LOOM_WEB_WORKERS") }}
    {{- if and (not $serves) (hasKey $workerSizes $k) }}{{ $v = get $workerSizes $k }}{{ end }}
    - name: {{ $k }}
      value: {{ $v | toString | quote }}
    {{- end }}
    {{- end }}
    {{- include "loom.podEnv" $ | nindent 4 }}
    {{- with include "loom.pgEnv" $ }}
    {{- . | nindent 4 }}
    {{- end }}
    {{- with include "loom.tlsEnv" $ }}
    {{- . | nindent 4 }}
    {{- end }}
    - name: LOOM_SETTINGS_FILE
      value: /app/config/loom.yaml
    {{- if .serves }}
    - name: LOOM_BACKGROUND_WORKERS
      value: {{ ternary "off" "auto" $.Values.workers.enabled | quote }}
    {{- if (($.Values.postgres | default dict).connectionBudget) }}
    # The budget counts the leading web pod's workers as one child process.
    - name: LOOM_WORKERS_PROCESS
      value: child
    {{- end }}
    {{- else }}
    - name: LOOM_SERVES_TRAFFIC
      value: "false"
    - name: LOOM_WEB_WORKERS
      value: "1"
    - name: LOOM_BACKGROUND_WORKERS
      value: auto
    - name: LOOM_WORKERS_PROCESS
      value: inline
    {{- $formingName := "LOOM_CODE_SHARD_FORMING_S" }}
    {{- if and (eq (int $.Values.workers.replicaCount) 1) ($.Values.postgres | default dict).host }}
    {{- /* A single workers pod has no cell to form with: it clones before it runs rather
    than waiting the forming window, unless env, extraEnv, secrets.extra or settingsFile
    sets the setting. This entry wins over existingSecret and envFrom, which the chart
    cannot read. */}}
    {{- $settingsFile := dict }}
    {{- $_ := include "loom.settingsFileMap" (list $ $settingsFile) }}
    {{- $own := or (hasKey $.Values.env $formingName) (hasKey $.Values.secrets.extra $formingName) (hasKey $settingsFile "code_shard_forming_s") }}
    {{- range $.Values.extraEnv }}{{ if eq .name $formingName }}{{ $own = true }}{{ end }}{{ end }}
    {{- if not $own }}
    - name: {{ $formingName }}
      value: "0"
    {{- end }}
    {{- end }}
    {{- end }}
    {{- if and $serves (not $.Values.workers.enabled) }}
    {{- /* No compiler tier on a web pod that can lead the workers, unless the operator
    turns one on: the env wins over the settings file, so a name settingsFile sets gets
    no entry here. With workers.enabled the web pods run no workers, and a "false" would
    only make them report the workers pods' tiers as off. */}}
    {{- $settingsFile := dict }}
    {{- $_ := include "loom.settingsFileMap" (list $ $settingsFile) }}
    {{- range $name := include "loom.compilerTierNames" $ | fromJsonArray }}
    {{- $own := or (hasKey $.Values.env $name) (hasKey $settingsFile (trimPrefix "LOOM_" $name | lower)) }}
    {{- range $.Values.extraEnv }}{{ if eq .name $name }}{{ $own = true }}{{ end }}{{ end }}
    {{- if not $own }}
    - name: {{ $name }}
      value: "false"
    {{- end }}
    {{- end }}
    {{- end }}
    {{- if and $serves (include "loom.webClonesNoMirror" $) }}
    # The workers pods clone the git mirrors; a web pod clones none.
    - name: LOOM_CODE_MIRROR_WARMUP
      value: "false"
    - name: LOOM_CODE_HISTORY_CLONE_ON_READ
      value: "false"
    {{- end }}
    {{- if not (hasKey $.Values.env "LOOM_CODE_SCIP_CLANG_JOBS") }}
    # A web pod that leads the workers runs one scip-clang job inside its limits.
    - name: LOOM_CODE_SCIP_CLANG_JOBS
      value: {{ ternary $.Values.workers.scipClangJobs 1 (not $serves) | quote }}
    {{- end }}
    {{- with $.Values.extraEnv }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  {{- include "loom.probes" $ | nindent 2 }}
  resources:
    {{- include "loom.resources" (dict "root" $ "workers" (not $serves) "resources" .resources "path" .resourcesPath) | nindent 4 }}
  securityContext:
    {{- mergeOverwrite (deepCopy $.Values.securityContext) $.Values.sandbox.securityContext | toYaml | nindent 4 }}
  volumeMounts:
    {{- include "loom.volumeMounts" $ | nindent 4 }}
    {{- with $.Values.extraVolumeMounts }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end }}

{{/* The bundled ClickHouse starts with the release: wait for it rather than
crash-loop. An external ClickHouse is up already. */}}
{{- define "loom.waitForDevClickhouse" -}}
{{- if .Values.devClickhouse.enabled }}
initContainers:
  - name: wait-for-clickhouse
    image: {{ include "loom.image" . }}
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    command:
      - python
      - -c
      - |
        import time, urllib.request
        while True:
            try:
                urllib.request.urlopen("http://{{ include "loom.chHost" . }}:8123/ping", timeout=3)
                break
            except OSError:
                time.sleep(2)
    resources:
      requests: { cpu: 10m, memory: 32Mi }
      limits: { cpu: 100m, memory: 64Mi }
    securityContext:
      {{- toYaml .Values.securityContext | nindent 6 }}
{{- end }}
{{- end }}

{{/* Pod spec fields the Deployments, the hook Jobs and the analytics export
share; `serviceAccount` names another account than the release's. */}}
{{- define "loom.podCommon" -}}
{{- $sa := .serviceAccount -}}
{{- with .root -}}
serviceAccountName: {{ default (include "loom.serviceAccountName" .) $sa }}
automountServiceAccountToken: {{ .Values.serviceAccount.automountToken }}
# Service links would inject LOOM_SERVICE_HOST and the like into Loom's env namespace.
enableServiceLinks: false
{{- if not .Values.sandbox.hostUsers }}
hostUsers: false
{{- else if eq (dig "procMount" "" .Values.sandbox.securityContext) "Unmasked" }}
{{- fail "sandbox.securityContext.procMount: Unmasked needs sandbox.hostUsers: false" }}
{{- end }}
terminationGracePeriodSeconds: {{ include "loom.terminationGrace" . }}
securityContext:
  {{- toYaml .Values.podSecurityContext | nindent 2 }}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.priorityClassName }}
priorityClassName: {{ . }}
{{- end }}
{{- with .Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}
{{- end }}

{{/* Every address but `networkPolicy.egressExcept`, as NetworkPolicy peers. */}}
{{- define "loom.anywhereBut" -}}
{{- $v4 := list }}{{- $v6 := list }}
{{- range .Values.networkPolicy.egressExcept }}
{{- if contains ":" . }}{{ $v6 = append $v6 . }}{{ else }}{{ $v4 = append $v4 . }}{{ end }}
{{- end -}}
- ipBlock:
    cidr: 0.0.0.0/0
    {{- with $v4 }}
    except:
      {{- toYaml . | nindent 6 }}
    {{- end }}
- ipBlock:
    cidr: ::/0
    {{- with $v6 }}
    except:
      {{- toYaml . | nindent 6 }}
    {{- end }}
{{- end }}
