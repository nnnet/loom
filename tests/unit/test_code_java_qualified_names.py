"""Java qualified names do not change: `parse_java` over every `.java` file of the code-lane
corpus gives the rows of a committed literal. Stored symbol ids, other files' edges into
them, memory code links and the JVM compiler tier's converter all key on this spelling
(`<file scope>::<Outer>.<Inner>.<member>`). A change that adds a `.java` corpus file adds its
rows; none changes a row."""

from __future__ import annotations

import posixpath

import pytest

from tests.code_lanes.corpus import ROOT, fixture_paths

pytest.importorskip("tree_sitter_java")

from server.code.domain.extract.lang_java import parse_java

# (qualified name, kind, signature, start line, end line) per file, in parse order
FROZEN: dict[str, list[tuple[str, str, str, int, int]]] = {
    "java/src/main/java/com/acme/audit/AuditTagged.java": [
        (
            "java.src.main.java.com.acme.audit.AuditTagged::AuditTagged",
            "interface",
            "interface AuditTagged",
            4,
            6,
        ),
        (
            "java.src.main.java.com.acme.audit.AuditTagged::AuditTagged.auditTag",
            "function",
            "()",
            5,
            5,
        ),
    ],
    "java/src/main/java/com/acme/legacy/CrudRepository.java": [
        (
            "java.src.main.java.com.acme.legacy.CrudRepository::CrudRepository",
            "interface",
            "interface CrudRepository",
            4,
            6,
        ),
        (
            "java.src.main.java.com.acme.legacy.CrudRepository::CrudRepository.loadLegacy",
            "function",
            "(long id)",
            5,
            5,
        ),
    ],
    "java/src/main/java/com/acme/model/User.java": [
        ("java.src.main.java.com.acme.model.User::User", "record", "record User", 4, 4),
    ],
    "java/src/main/java/com/acme/repo/AccountCrud.java": [
        (
            "java.src.main.java.com.acme.repo.AccountCrud::AccountCrud",
            "interface",
            "interface AccountCrud",
            7,
            7,
        ),
    ],
    "java/src/main/java/com/acme/repo/AuditedRepository.java": [
        (
            "java.src.main.java.com.acme.repo.AuditedRepository::AuditedRepository",
            "class",
            "class AuditedRepository",
            7,
            16,
        ),
        (
            "java.src.main.java.com.acme.repo.AuditedRepository::AuditedRepository.AuditedRepository",
            "function",
            "(Repository<T, ID> inner)",
            8,
            10,
        ),
        (
            "java.src.main.java.com.acme.repo.AuditedRepository::AuditedRepository.auditTag",
            "function",
            "()",
            12,
            15,
        ),
    ],
    "java/src/main/java/com/acme/repo/CachedRepository.java": [
        (
            "java.src.main.java.com.acme.repo.CachedRepository::CachedRepository",
            "class",
            "class CachedRepository",
            10,
            28,
        ),
        (
            "java.src.main.java.com.acme.repo.CachedRepository::CachedRepository.CachedRepository",
            "function",
            "(Repository<T, ID> inner)",
            15,
            17,
        ),
        (
            "java.src.main.java.com.acme.repo.CachedRepository::CachedRepository.all",
            "function",
            "()",
            19,
            22,
        ),
        (
            "java.src.main.java.com.acme.repo.CachedRepository::CachedRepository.byId",
            "function",
            "(ID id)",
            24,
            27,
        ),
    ],
    "java/src/main/java/com/acme/repo/Repository.java": [
        (
            "java.src.main.java.com.acme.repo.Repository::Repository",
            "interface",
            "interface Repository",
            6,
            10,
        ),
        ("java.src.main.java.com.acme.repo.Repository::Repository.all", "function", "()", 7, 7),
        (
            "java.src.main.java.com.acme.repo.Repository::Repository.byId",
            "function",
            "(ID id)",
            9,
            9,
        ),
    ],
    "java/src/main/java/com/acme/repo/UserCrud.java": [
        (
            "java.src.main.java.com.acme.repo.UserCrud::UserCrud",
            "interface",
            "interface UserCrud",
            7,
            7,
        ),
    ],
    "java/src/main/java/com/acme/repo/UserRepository.java": [
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository",
            "class",
            "class UserRepository",
            11,
            45,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.UserRepository",
            "function",
            "(JdbcTemplate jdbc)",
            14,
            16,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.findByEmail",
            "function",
            "(String email)",
            18,
            19,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.byId",
            "function",
            "(int id)",
            21,
            22,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.all",
            "function",
            "()",
            24,
            26,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.rename",
            "function",
            "(long id, String name)",
            28,
            36,
        ),
        (
            "java.src.main.java.com.acme.repo.UserRepository::UserRepository.migrate",
            "function",
            "(Connection c)",
            38,
            44,
        ),
    ],
    "java/src/main/java/com/acme/web/BookController.java": [
        (
            "java.src.main.java.com.acme.web.BookController::BookController",
            "class",
            "class BookController",
            6,
            13,
        ),
        (
            "java.src.main.java.com.acme.web.BookController::BookController.bookByIsbn",
            "function",
            "(String isbn, String fields)",
            8,
            9,
        ),
        (
            "java.src.main.java.com.acme.web.BookController::BookController.allBooks",
            "function",
            "()",
            11,
            12,
        ),
    ],
    "java/src/main/java/com/acme/web/OrderResource.java": [
        (
            "java.src.main.java.com.acme.web.OrderResource::OrderResource",
            "class",
            "class OrderResource",
            8,
            20,
        ),
        (
            "java.src.main.java.com.acme.web.OrderResource::OrderResource.orderById",
            "function",
            '(@PathParam("id") long id)',
            10,
            12,
        ),
        (
            "java.src.main.java.com.acme.web.OrderResource::OrderResource.createOrder",
            "function",
            "(String body)",
            14,
            15,
        ),
        (
            "java.src.main.java.com.acme.web.OrderResource::OrderResource.orderLines",
            "function",
            '(@PathParam("id") long id)',
            18,
            19,
        ),
    ],
    "java/src/main/java/com/acme/web/UserController.java": [
        (
            "java.src.main.java.com.acme.web.UserController::UserController",
            "class",
            "class UserController",
            6,
            23,
        ),
        (
            "java.src.main.java.com.acme.web.UserController::UserController.listUsers",
            "function",
            "()",
            11,
            12,
        ),
        (
            "java.src.main.java.com.acme.web.UserController::UserController.userById",
            "function",
            "(@PathVariable long id)",
            14,
            15,
        ),
        (
            "java.src.main.java.com.acme.web.UserController::UserController.disableUser",
            "function",
            "(@PathVariable long id)",
            17,
            19,
        ),
        (
            "java.src.main.java.com.acme.web.UserController::UserController.resetUsers",
            "function",
            "()",
            21,
            22,
        ),
    ],
    "kotlin/inventory/src/main/java/com/acme/inventory/legacy/LegacyLedger.java": [
        (
            "kotlin.inventory.src.main.java.com.acme.inventory.legacy.LegacyLedger::LegacyLedger",
            "class",
            "class LegacyLedger",
            8,
            23,
        ),
        (
            "kotlin.inventory.src.main.java.com.acme.inventory.legacy.LegacyLedger::LegacyLedger.LegacyLedger",
            "function",
            "(Clock clock)",
            12,
            14,
        ),
        (
            "kotlin.inventory.src.main.java.com.acme.inventory.legacy.LegacyLedger::LegacyLedger.postEntry",
            "function",
            "(String sku, int count)",
            16,
            18,
        ),
        (
            "kotlin.inventory.src.main.java.com.acme.inventory.legacy.LegacyLedger::LegacyLedger.entries",
            "function",
            "()",
            20,
            22,
        ),
    ],
    "scala/billing/src/main/java/com/acme/billing/legacy/Daybook.java": [
        (
            "scala.billing.src.main.java.com.acme.billing.legacy.Daybook::Daybook",
            "class",
            "class Daybook",
            3,
            5,
        ),
        (
            "scala.billing.src.main.java.com.acme.billing.legacy.Daybook::Daybook.recordEntry",
            "function",
            "(String id, int pence)",
            4,
            4,
        ),
    ],
}


def test_java_qualified_names_are_frozen() -> None:
    java = sorted(p for p in fixture_paths() if p.endswith(".java"))
    assert java == sorted(FROZEN), "a `.java` corpus file adds its rows to FROZEN"
    for rel in java:
        with open(posixpath.join(ROOT, rel), "rb") as fh:
            pf = parse_java(rel, fh.read())
        rows = [
            (s.qualified_name, s.kind, s.signature, s.start_line, s.end_line) for s in pf.symbols
        ]
        assert rows == FROZEN[rel], rel
