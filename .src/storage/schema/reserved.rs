//! The words each server reserves, held against every name the scripts
//! give: a name a server reserves is quoted wherever its scripts write it,
//! and an index the server holds already is not made again. SQL Server's
//! scripts wrote `open` and `save` bare until 2026-12-09, and could not be
//! run.

use super::super::database::Server;
use super::{Database, LOGIN, OWNER, SCHEMA, TABLES, dialect, scripts};

/// SQL Server's reserved keywords, as *Reserved Keywords (Transact-SQL)*
/// on learn.microsoft.com lists them (read 2026-12-09); `WITHIN GROUP`,
/// two words, is no name.
const TSQL: &str = "ADD ALL ALTER AND ANY AS ASC AUTHORIZATION BACKUP BEGIN BETWEEN BREAK \
    BROWSE BULK BY CASCADE CASE CHECK CHECKPOINT CLOSE CLUSTERED COALESCE COLLATE COLUMN \
    COMMIT COMPUTE CONSTRAINT CONTAINS CONTAINSTABLE CONTINUE CONVERT CREATE CROSS CURRENT \
    CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER CURSOR DATABASE DBCC DEALLOCATE \
    DECLARE DEFAULT DELETE DENY DESC DISK DISTINCT DISTRIBUTED DOUBLE DROP DUMP ELSE END \
    ERRLVL ESCAPE EXCEPT EXEC EXECUTE EXISTS EXIT EXTERNAL FETCH FILE FILLFACTOR FOR FOREIGN \
    FREETEXT FREETEXTTABLE FROM FULL FUNCTION GOTO GRANT GROUP HAVING HOLDLOCK IDENTITY \
    IDENTITY_INSERT IDENTITYCOL IF IN INDEX INNER INSERT INTERSECT INTO IS JOIN KEY KILL LEFT \
    LIKE LINENO LOAD MERGE NATIONAL NOCHECK NONCLUSTERED NOT NULL NULLIF OF OFF OFFSETS ON \
    OPEN OPENDATASOURCE OPENQUERY OPENROWSET OPENXML OPTION OR ORDER OUTER OVER PERCENT PIVOT \
    PLAN PRECISION PRIMARY PRINT PROC PROCEDURE PUBLIC RAISERROR READ READTEXT RECONFIGURE \
    REFERENCES REPLICATION RESTORE RESTRICT RETURN REVERT REVOKE RIGHT ROLLBACK ROWCOUNT \
    ROWGUIDCOL RULE SAVE SCHEMA SECURITYAUDIT SELECT SEMANTICKEYPHRASETABLE \
    SEMANTICSIMILARITYDETAILSTABLE SEMANTICSIMILARITYTABLE SESSION_USER SET SETUSER SHUTDOWN \
    SOME STATISTICS SYSTEM_USER TABLE TABLESAMPLE TEXTSIZE THEN TO TOP TRAN TRANSACTION \
    TRIGGER TRUNCATE TRY_CONVERT TSEQUAL UNION UNIQUE UNPIVOT UPDATE UPDATETEXT USE USER \
    VALUES VARYING VIEW WAITFOR WHEN WHERE WHILE WITH WRITETEXT";

/// PostgreSQL's key words that are reserved, or reserved but as a function
/// or a type, as Appendix C of the PostgreSQL 19 documentation lists them
/// (read 2026-12-09): no column, table or index may be named one bare.
const POSTGRESQL: &str = "ALL ANALYSE ANALYZE AND ANY ARRAY AS ASC ASYMMETRIC AUTHORIZATION \
    BINARY BOTH CASE CAST CHECK COLLATE COLLATION COLUMN CONCURRENTLY CONSTRAINT CREATE CROSS \
    CURRENT_CATALOG CURRENT_DATE CURRENT_ROLE CURRENT_SCHEMA CURRENT_TIME CURRENT_TIMESTAMP \
    CURRENT_USER DEFAULT DEFERRABLE DESC DISTINCT DO ELSE END FALSE FETCH FOR FOREIGN FREEZE \
    FROM FULL GRANT GROUP HAVING ILIKE IN INITIALLY INNER INTERSECT INTO IS ISNULL JOIN \
    LATERAL LEADING LEFT LIKE LIMIT LOCALTIME LOCALTIMESTAMP NATURAL NOT NOTNULL NULL OFFSET \
    ON ONLY OR ORDER OUTER OVERLAPS PLACING PRIMARY REFERENCES RETURNING RIGHT SELECT \
    SESSION_USER SIMILAR SOME SYMMETRIC SYSTEM_USER TABLE TABLESAMPLE THEN TO TRAILING TRUE \
    UNION UNIQUE USER USING VARIADIC VERBOSE WHEN WHERE WINDOW WITH";

/// Whether `server` reserves `name`. MariaDB's list is not held: its
/// scripts quote every name, which the test below holds.
fn reserves(server: Server, name: &str) -> bool {
    let words = match server {
        Server::SqlServer => TSQL,
        Server::PostgreSql => POSTGRESQL,
        Server::MariaDb => "",
    };
    words
        .split_whitespace()
        .any(|word| word.eq_ignore_ascii_case(name))
}

/// Every name the scripts quote where their server does: each database's,
/// and each table's, its columns', its key's and unique constraint's, its
/// indexes' and the flags they filter on.
fn names() -> Vec<String> {
    let mut names: Vec<String> = Database::ALL
        .iter()
        .map(|database| database.name().to_string())
        .collect();
    for table in TABLES {
        names.push(table.name.to_string());
        names.push(format!("{}_key", table.name));
        names.push(format!("{}_unique", table.name));
        names.extend(table.columns.iter().map(|column| column.name.to_string()));
        for index in table.indexes {
            names.push(index.name.to_string());
            names.extend(index.only.map(str::to_string));
        }
    }
    names
}

/// Whether `text` writes `name` bare outside its comments: as a word of its
/// own, neither in brackets nor in backticks.
fn bare(text: &str, name: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '[' | ']' | '`');
    text.lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .flat_map(|line| line.split(|c: char| !word(c)))
        .any(|token| token == name)
}

#[test]
fn every_name_is_quoted_where_its_server_reserves_it() {
    // Bare on every server, and reserved by none.
    for name in [SCHEMA, OWNER, LOGIN] {
        for server in Server::ALL {
            assert!(!reserves(server, name), "{server:?} reserves {name}");
        }
    }
    let names = names();
    for server in Server::ALL {
        let scripts = scripts(server);
        for name in &names {
            let written = dialect::quoted(server, name);
            if server != Server::PostgreSql {
                assert_ne!(&written, name, "{server:?} quotes every name");
            }
            if !reserves(server, name) {
                continue;
            }
            assert_ne!(&written, name, "{server:?} reserves {name}");
            for (file, text) in &scripts {
                assert!(!bare(text, name), "{server:?} {file} writes {name} bare");
            }
        }
    }
    // The names the scripts could not be run for: each held above.
    for name in ["open", "save"] {
        assert!(names.iter().any(|named| named == name), "{name}");
        assert!(reserves(Server::SqlServer, name), "{name}");
    }
}

#[test]
fn an_index_its_server_holds_already_is_not_made_again() {
    for server in Server::ALL {
        let scripts = scripts(server);
        let made = |name: &str| {
            let creates = format!("CREATE INDEX {} ", dialect::quoted(server, name));
            scripts.iter().any(|(_, text)| text.contains(&creates))
        };
        assert!(
            !made("secret_name"),
            "{server:?}: its unique name indexes it"
        );
        assert!(made("operator_act_node"), "{server:?}");
        assert_eq!(
            made("operator_act_open"),
            server != Server::MariaDb,
            "{server:?}: written in full on MariaDB, it is operator_act_node"
        );
        for (file, text) in &scripts {
            let mut indexed: Vec<&str> = Vec::new();
            for line in text
                .lines()
                .filter(|line| line.starts_with("CREATE INDEX "))
            {
                let what = line.split_once(" ON ").map_or(line, |(_, on)| on);
                assert!(!indexed.contains(&what), "{server:?} {file}: {line}");
                indexed.push(what);
            }
        }
    }
}
