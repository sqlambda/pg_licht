#include <gtest/gtest.h>
#include <chrono>
#include <cstdlib>
#ifdef _WIN32
#include <io.h>
#include <process.h>
#else
#include <unistd.h>
#endif
#include <sstream>
#include <filesystem>
#include <fstream>
#include <sys/stat.h>
#if defined(__GNUC__) && !defined(__clang__)
// GCC-only false positive inside <regex> internals at -O1+; Clang doesn't
// have this warning group at all, and with -Werror active it would hard-fail
// on "unknown warning group" if this pragma weren't guarded.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#endif
#include <regex>
#if defined(__GNUC__) && !defined(__clang__)
#pragma GCC diagnostic pop
#endif
#include "server.h"

// What the suite uses of POSIX that Windows spells otherwise or has not.
// getpid is there under its own name, which the build lets through with
// _CRT_NONSTDC_NO_WARNINGS; the environment is set through _putenv_s, where an
// empty value removes the variable; and a file has no mode to set.
#ifdef _WIN32
// Windows' headers, which server.h brings in for Winsock, still define the
// keywords of 16-bit pointers as macros that expand to nothing, and two tests
// name their readings `near` and `far`. Nothing after this line needs them.
#undef near
#undef far
using mode_t = int;
static int setenv(const char* name, const char* value, int) { return _putenv_s(name, value); }
static int unsetenv(const char* name) { return _putenv_s(name, ""); }
static void set_mode(const std::string&, mode_t) {}
#else
static void set_mode(const std::string& path, mode_t mode) { ::chmod(path.c_str(), mode); }
#endif

// A path under the system's temporary directory that no other run of the
// suite has: /tmp is not everywhere, and neither is mkdtemp.
static std::string fresh_temp_path(const std::string& stem, const std::string& suffix = "") {
  static int counter = 0;
  const auto path = std::filesystem::temp_directory_path() /
      (stem + "_" + std::to_string(getpid()) + "_" + std::to_string(counter++) + suffix);
  return path.string();
}

// Server version as libpq reports it (e.g. 160004 for 16.4), for gating tests
// on features that require a minimum PostgreSQL major -- explainQuery's
// GENERIC_PLAN path needs 16+.
static int pg_server_version_num(const std::string& url) {
  pqxx::connection c(url);
  return c.server_version();
}

class PostgresMCPServerTest : public ::testing::Test {
protected:
  static pqxx::connection* admin_conn;
  static PostgresMCPServer* srv;
  static std::string test_dbname;
  static std::string base_url;
  static std::string test_url;

  static void SetUpTestSuite() {
    const char* env_url = std::getenv("DATABASE_URL");
    base_url = env_url;

    // from_url picks host capacity up from the environment, so a developer who
    // exports these for their own cluster would otherwise change what the
    // hostCapacity tests see.
    ::unsetenv("PG_LICHT_HOST_RAM_MB");
    ::unsetenv("PG_LICHT_HOST_VCPUS");
    ::unsetenv("PG_LICHT_HOST_STORAGE");
    ::unsetenv("PG_LICHT_HOST_NOTE");

    try {
      admin_conn = new pqxx::connection(base_url);

      test_dbname = "pg_licht_test_" + std::to_string(getpid());

      pqxx::nontransaction ntxn(*admin_conn);
      pqxx::result check_res = ntxn.exec(
        "SELECT 1 FROM pg_database WHERE datname = " + ntxn.quote(test_dbname)
      );

      if (!check_res.empty()) {
        ADD_FAILURE() << "Test database " << test_dbname << " already exists. Remove it before running tests.";
        return;
      }

      ntxn.exec("CREATE DATABASE \"" + test_dbname + "\"");
      ntxn.commit();

      std::regex dbname_re(R"(\bdbname\s*=\s*\S+)");
      if (std::regex_search(base_url, dbname_re)) {
        test_url = std::regex_replace(base_url, dbname_re, "dbname=" + test_dbname);
      } else {
        size_t db_pos = base_url.rfind("/");
        if (db_pos != std::string::npos) {
          test_url = base_url.substr(0, db_pos + 1) + test_dbname;
        } else {
          test_url = base_url + " dbname=" + test_dbname;
        }
      }

      srv = new PostgresMCPServer(test_url);

      pqxx::connection test_conn(test_url);
      pqxx::work txn(test_conn);

      txn.exec("CREATE SCHEMA grocery");

      txn.exec(
        "CREATE TABLE grocery.users ("
        "  id    SERIAL PRIMARY KEY,"
        "  name  VARCHAR(100) NOT NULL,"
        "  email VARCHAR(200) UNIQUE"
        ")"
      );
      txn.exec("COMMENT ON TABLE grocery.users IS 'user account records'");
      txn.exec("COMMENT ON COLUMN grocery.users.email IS 'unique email address'");
      txn.exec("INSERT INTO grocery.users(name, email) VALUES ('Alice', 'alice@example.com')");
      txn.exec("INSERT INTO grocery.users(name, email) VALUES ('Bob', 'bob@example.com')");
      txn.exec("ANALYZE grocery.users");

      txn.exec(
        "CREATE TABLE grocery.orders ("
        "  id      SERIAL PRIMARY KEY,"
        "  user_id INT NOT NULL REFERENCES grocery.users(id),"
        "  amount  NUMERIC(10,2) CHECK (amount > 0)"
        ")"
      );
      txn.exec("INSERT INTO grocery.orders(user_id, amount) VALUES (1, 99.99)");
      txn.exec("ANALYZE grocery.orders");

      txn.exec("ALTER TABLE grocery.orders ENABLE ROW LEVEL SECURITY");
      txn.exec(
        "CREATE POLICY orders_owner_only ON grocery.orders"
        " FOR SELECT USING (user_id = current_setting('app.user_id', true)::int)"
      );

      txn.exec("CREATE SEQUENCE grocery.order_number_seq START 100 INCREMENT 1");
      txn.exec("COMMENT ON SEQUENCE grocery.order_number_seq IS 'external order numbering'");

      txn.exec(
        "CREATE TABLE grocery.user_account_log ("
        "  id         SERIAL PRIMARY KEY,"
        "  user_id    INT REFERENCES grocery.users(id),"
        "  action     TEXT,"
        "  logged_at  TIMESTAMPTZ DEFAULT now()"
        ")"
      );

      txn.exec("CREATE TABLE grocery.bare_notes (note TEXT)");

      txn.exec(
        "CREATE TABLE grocery.order_tags ("
        "  order_id INT  NOT NULL REFERENCES grocery.orders(id),"
        "  tag      TEXT NOT NULL,"
        "  PRIMARY KEY (order_id, tag)"
        ")"
      );
      txn.exec("INSERT INTO grocery.order_tags(order_id, tag) VALUES (1, 'organic')");

      txn.exec(
        "CREATE TABLE grocery.product_refs ("
        "  id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),"
        "  name TEXT"
        ")"
      );
      txn.exec("INSERT INTO grocery.product_refs(id, name) VALUES ('550e8400-e29b-41d4-a716-446655440000', 'Widget')");

      txn.exec(
        "CREATE FUNCTION grocery.log_user_action() RETURNS trigger LANGUAGE plpgsql AS $$\n"
        "BEGIN\n"
        "  INSERT INTO grocery.user_account_log(user_id, action) VALUES (NEW.id, TG_OP);\n"
        "  RETURN NEW;\n"
        "END;\n"
        "$$"
      );
      txn.exec("COMMENT ON FUNCTION grocery.log_user_action() IS 'audit trigger for user table'");
      txn.exec(
        "CREATE TRIGGER trg_user_audit"
        " AFTER INSERT OR UPDATE ON grocery.users"
        " FOR EACH ROW EXECUTE FUNCTION grocery.log_user_action()"
      );
      txn.exec(
        "CREATE TRIGGER trg_user_audit_conditional"
        " AFTER UPDATE ON grocery.users"
        " FOR EACH ROW WHEN (OLD.name IS DISTINCT FROM NEW.name)"
        " EXECUTE FUNCTION grocery.log_user_action()"
      );
      txn.exec(
        "CREATE FUNCTION grocery.get_user_count() RETURNS bigint LANGUAGE sql AS $$"
        " SELECT COUNT(*) FROM grocery.users; $$"
      );

      txn.exec(
        "CREATE VIEW grocery.active_users AS "
        "  SELECT id, name FROM grocery.users WHERE name IS NOT NULL"
      );

      txn.exec(
        "CREATE MATERIALIZED VIEW grocery.user_stats AS "
        "  SELECT COUNT(*) AS user_count FROM grocery.users"
      );

      txn.exec("CREATE UNIQUE INDEX ON grocery.user_stats(user_count)");
      txn.exec("REFRESH MATERIALIZED VIEW grocery.user_stats");
      txn.exec("ANALYZE grocery.user_stats");

      txn.exec("CREATE TYPE grocery.order_status AS ENUM ('pending', 'processing', 'shipped', 'delivered', 'cancelled')");
      txn.exec("COMMENT ON TYPE grocery.order_status IS 'status of a customer order'");
      txn.exec("ALTER TABLE grocery.orders ADD COLUMN status grocery.order_status DEFAULT 'pending'");
      txn.exec("CREATE TYPE grocery.user_role AS ENUM ('admin', 'user', 'guest')");
      txn.exec("CREATE TYPE grocery.unused_enum AS ENUM ('x', 'y')");

      txn.exec(
        "CREATE TABLE grocery.role_settings ("
        "  role         grocery.user_role PRIMARY KEY,"
        "  max_sessions INT DEFAULT 5"
        ")"
      );
      txn.exec("INSERT INTO grocery.role_settings(role) VALUES ('admin')");

      txn.exec("CREATE TYPE grocery.address AS (street TEXT, city TEXT, zip_code TEXT)");
      txn.exec("COMMENT ON TYPE grocery.address IS 'postal address components'");
      txn.exec("ALTER TABLE grocery.users ADD COLUMN home_address grocery.address");

      txn.exec("CREATE DOMAIN grocery.positive_amount AS NUMERIC(10,2) NOT NULL DEFAULT 0 CHECK (VALUE >= 0)");
      txn.exec("COMMENT ON DOMAIN grocery.positive_amount IS 'a non-negative monetary amount'");
      txn.exec("ALTER TABLE grocery.bare_notes ADD COLUMN price grocery.positive_amount");

      txn.exec("CREATE EXTENSION IF NOT EXISTS postgres_fdw");

      // Deliberately NOT in public, and in a schema that is on nobody's
      // search_path: "extensions" is the usual convention for keeping an
      // operator's tooling out of the application's schemas, and an
      // unqualified pgstattuple() cannot resolve here. Every tableBloat test
      // below is therefore also a regression test for schema qualification --
      // they all failed with "pgstattuple is not installed" when the tool
      // relied on name resolution.
      txn.exec("CREATE SCHEMA extensions");
      txn.exec("COMMENT ON SCHEMA extensions IS 'operator tooling, off the default search_path'");
      txn.exec("CREATE EXTENSION IF NOT EXISTS pgstattuple SCHEMA extensions");
      // Same reasoning for pg_buffercache: out of public, so the buffer cache
      // tools are exercised against a schema-qualified lookup rather than
      // whatever happens to be on the role's search_path.
      txn.exec("CREATE EXTENSION IF NOT EXISTS pg_buffercache SCHEMA extensions");
      // hypopg, also out of public. Optional: it is third-party rather than
      // contrib and is not packaged everywhere, so the tests that need it skip
      // rather than fail when it is absent.
      //
      // The savepoint is what makes that true, and catching the exception is
      // not enough on its own: a failed statement poisons the whole
      // transaction, so every command after it errors with 25P02 until a
      // rollback -- which took the rest of this fixture down with it. Same
      // reason explain_query and evaluate_index wrap their EXPLAINs.
      try {
        pqxx::subtransaction sub{txn};
        sub.exec("CREATE EXTENSION IF NOT EXISTS hypopg SCHEMA extensions");
        sub.commit();
      } catch (const std::exception&) {
      }
      txn.exec(
        "CREATE SERVER grocery_remote FOREIGN DATA WRAPPER postgres_fdw"
        " OPTIONS (host 'localhost', dbname 'probe', port '5432')"
      );
      txn.exec(
        "CREATE FOREIGN TABLE grocery.remote_orders (id INT, amount NUMERIC)"
        " SERVER grocery_remote OPTIONS (schema_name 'public', table_name 'orders')"
      );
      txn.exec("COMMENT ON FOREIGN TABLE grocery.remote_orders IS 'orders mirrored from a remote system'");

      txn.exec("CREATE COLLATION grocery.case_sensitive_c FROM \"C\"");
      txn.exec("COMMENT ON COLLATION grocery.case_sensitive_c IS 'byte-order comparison, copied from C'");

      txn.exec(
        "CREATE FUNCTION grocery.probe_event_trigger_fn() RETURNS event_trigger"
        " LANGUAGE plpgsql AS $$ BEGIN END; $$"
      );
      txn.exec(
        "CREATE EVENT TRIGGER grocery_ddl_audit ON ddl_command_end"
        " EXECUTE FUNCTION grocery.probe_event_trigger_fn()"
      );
      txn.exec("COMMENT ON EVENT TRIGGER grocery_ddl_audit IS 'audits DDL changes'");

      txn.exec("CREATE PUBLICATION grocery_users_pub FOR TABLE grocery.users");

      txn.exec("CREATE TYPE grocery.price_range AS RANGE (subtype = numeric)");

      txn.exec("CREATE TABLE grocery.events (id bigint, at date NOT NULL, note text) PARTITION BY RANGE (at)");
      txn.exec("CREATE TABLE grocery.events_2026_01 PARTITION OF grocery.events FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')");
      txn.exec("CREATE TABLE grocery.events_2026_02 PARTITION OF grocery.events FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')");
      txn.exec("CREATE TABLE grocery.events_default PARTITION OF grocery.events DEFAULT");
      txn.exec("INSERT INTO grocery.events VALUES (1,'2026-01-15','a'),(2,'2026-01-16','b'),(3,'2026-02-02','c'),(4,'2030-06-01','late')");
      txn.exec("ANALYZE grocery.events");

      txn.exec("CREATE STATISTICS grocery.orders_stats (dependencies) ON user_id, amount FROM grocery.orders");
      txn.exec("COMMENT ON STATISTICS grocery.orders_stats IS 'user_id/amount correlation'");

      txn.exec("CREATE RULE protect_bare_notes AS ON DELETE TO grocery.bare_notes DO INSTEAD NOTHING");

      txn.exec("CREATE FUNCTION grocery.add_ints(int, int) RETURNS int LANGUAGE sql AS 'SELECT $1 + $2'");
      txn.exec(
        "CREATE OPERATOR grocery.#+# (FUNCTION = grocery.add_ints, LEFTARG = int, RIGHTARG = int)"
      );

      txn.exec(
        "CREATE FUNCTION grocery.address_to_text(grocery.address) RETURNS text"
        " LANGUAGE sql AS 'SELECT ($1).street'"
      );
      txn.exec(
        "CREATE CAST (grocery.address AS text)"
        " WITH FUNCTION grocery.address_to_text(grocery.address) AS ASSIGNMENT"
      );

      txn.exec("CREATE TEXT SEARCH CONFIGURATION grocery.simple_english (COPY = pg_catalog.english)");

      // A table of its own for duplicateIndexes, so the index counts the other
      // tests assert on stay untouched. It carries one of every case the
      // detector has to get right: an exact duplicate, a prefix-redundant
      // index, and three near-misses that must NOT be reported -- a reversed
      // sort order, a partial index, and a unique index that happens to be a
      // prefix of a wider one.
      txn.exec(
        "CREATE TABLE grocery.index_zoo ("
        "  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,"
        "  a  INT,"
        "  b  INT,"
        "  c  TEXT,"
        "  d  TEXT"
        ")"
      );
      txn.exec("CREATE INDEX zoo_a_b     ON grocery.index_zoo (a, b)");
      txn.exec("CREATE INDEX zoo_a       ON grocery.index_zoo (a)");
      txn.exec("CREATE INDEX zoo_a_again ON grocery.index_zoo (a)");
      txn.exec("CREATE INDEX zoo_a_desc  ON grocery.index_zoo (a DESC)");
      txn.exec("CREATE INDEX zoo_a_part  ON grocery.index_zoo (a) WHERE b > 0");
      txn.exec("CREATE UNIQUE INDEX zoo_c_uq ON grocery.index_zoo (c)");
      txn.exec("CREATE UNIQUE INDEX zoo_c_d_uq ON grocery.index_zoo (c, d)");
      txn.exec("CREATE INDEX zoo_lower_c  ON grocery.index_zoo (lower(c))");
      txn.exec("CREATE INDEX zoo_lower_c2 ON grocery.index_zoo (lower(c))");

      // A per-table freeze override, so wraparoundStatus can be checked to
      // report the storage parameter rather than the server-wide default.
      txn.exec("ALTER TABLE grocery.index_zoo SET (autovacuum_freeze_max_age = 100000000)");

      // One index per access method indexBloat has to tell apart. They live on
      // index_zoo rather than on users so the index counts asserted elsewhere
      // stay put. The GIN index carries explicit fastupdate and
      // gin_pending_list_limit settings, since those are what make its
      // pending_pages readable and the tool reports them alongside.
      txn.exec("CREATE TABLE grocery.index_ams (id INT, doc TEXT, tags TEXT[], box_col BOX)");
      txn.exec("INSERT INTO grocery.index_ams(id, doc, tags, box_col)"
               " SELECT g, 'doc ' || g, ARRAY['t' || (g % 7), 'all'],"
               "        BOX(POINT(g, g), POINT(g + 1, g + 1))"
               " FROM generate_series(1, 500) AS g");
      txn.exec("CREATE INDEX ams_btree ON grocery.index_ams (id)");
      txn.exec("CREATE INDEX ams_gin   ON grocery.index_ams USING gin (tags)"
               " WITH (fastupdate = on, gin_pending_list_limit = 128)");
      txn.exec("CREATE INDEX ams_hash  ON grocery.index_ams USING hash (id)");
      // gist has no pgstat*index function, and is read with pgstattuple();
      // spgist and brin pgstattuple refuses, and the tool must say so by name
      // rather than fail with a bare error from the wrong function.
      txn.exec("CREATE INDEX ams_gist  ON grocery.index_ams USING gist (box_col)");
      txn.exec("CREATE INDEX ams_spgist ON grocery.index_ams USING spgist (box_col)");
      txn.exec("CREATE INDEX ams_brin  ON grocery.index_ams USING brin (id)");
      txn.exec("ANALYZE grocery.index_ams");

      // A partitioned index is a catalog entry with no storage of its own.
      txn.exec("CREATE TABLE grocery.index_parted (id INT, val TEXT) PARTITION BY RANGE (id)");
      txn.exec("CREATE TABLE grocery.index_parted_p1 PARTITION OF grocery.index_parted"
               " FOR VALUES FROM (0) TO (100)");
      txn.exec("CREATE INDEX parted_id_idx ON grocery.index_parted (id)");

      txn.exec("GRANT USAGE ON SCHEMA grocery TO PUBLIC");
      txn.exec("GRANT SELECT ON grocery.users TO PUBLIC");
      txn.exec("GRANT EXECUTE ON FUNCTION grocery.get_user_count() TO PUBLIC");
      txn.exec("DROP ROLE IF EXISTS tomato");
      txn.exec("DROP ROLE IF EXISTS carrot");
      txn.exec("CREATE ROLE tomato");
      txn.exec("CREATE ROLE carrot LOGIN");
      txn.exec("GRANT SELECT ON grocery.users TO tomato");
      txn.exec("GRANT tomato TO carrot");

      txn.commit();

    } catch (const std::exception& e) {
      ADD_FAILURE() << "SetUpTestSuite failed: " << e.what();
    }
  }

  static void TearDownTestSuite() {
    try {
      if (srv) {
        delete srv;
        srv = nullptr;
      }
      if (admin_conn) {
        pqxx::nontransaction ntxn(*admin_conn);
        // WITH (FORCE) terminates any remaining backends on the database. That
        // matters when the server under test is reached through a
        // transaction-mode pooler: the pooler keeps idle server connections
        // open to this database, and a plain DROP would fail with "database is
        // being accessed by other users". Matches the pgss fixture below.
        ntxn.exec("DROP DATABASE IF EXISTS \"" + test_dbname + "\" WITH (FORCE)");
        ntxn.exec("DROP ROLE IF EXISTS tomato");
        ntxn.exec("DROP ROLE IF EXISTS carrot");
        ntxn.commit();

        delete admin_conn;
        admin_conn = nullptr;
      }
    } catch (const std::exception& e) {
      ADD_FAILURE() << "TearDownTestSuite failed: " << e.what();
    }
  }

  void SetUp() override {
    if (!admin_conn || !srv) {
      GTEST_SKIP_("Database setup failed or DATABASE_URL not set");
    }
  }
};

pqxx::connection* PostgresMCPServerTest::admin_conn = nullptr;
PostgresMCPServer* PostgresMCPServerTest::srv = nullptr;
std::string PostgresMCPServerTest::test_dbname;
std::string PostgresMCPServerTest::base_url;
std::string PostgresMCPServerTest::test_url;

TEST_F(PostgresMCPServerTest, SchemasReturnsObject) {
  json result = srv->call_schemas();
  EXPECT_TRUE(result.is_object());
  EXPECT_GT(result.size(), 0);
}

TEST_F(PostgresMCPServerTest, SchemasContainsGrocery) {
  json result = srv->call_schemas();
  EXPECT_TRUE(result.contains("grocery"));
  EXPECT_TRUE(result["grocery"].contains("tables"));
  EXPECT_TRUE(result["grocery"]["tables"].is_array());

  auto tables = result["grocery"]["tables"];
  std::vector<std::string> table_names(tables.begin(), tables.end());
  EXPECT_NE(std::find(table_names.begin(), table_names.end(), "users"), table_names.end());
  EXPECT_NE(std::find(table_names.begin(), table_names.end(), "orders"), table_names.end());
}

TEST_F(PostgresMCPServerTest, SchemasExcludesSystemSchemas) {
  json result = srv->call_schemas();
  EXPECT_FALSE(result.contains("pg_catalog"));
  EXPECT_FALSE(result.contains("information_schema"));
}

TEST_F(PostgresMCPServerTest, SchemasHasRolesField) {
  json result = srv->call_schemas();
  ASSERT_TRUE(result.contains("grocery"));
  EXPECT_TRUE(result["grocery"].contains("roles"));
  EXPECT_TRUE(result["grocery"]["roles"].is_object());
}

TEST_F(PostgresMCPServerTest, SchemasRolesShowsGrantedPrivilege) {
  json result = srv->call_schemas();
  ASSERT_TRUE(result.contains("grocery"));
  ASSERT_TRUE(result["grocery"]["roles"].contains("PUBLIC"));
  auto& privs = result["grocery"]["roles"]["PUBLIC"];
  EXPECT_TRUE(std::any_of(privs.begin(), privs.end(),
    [](const json& p) { return p.get<std::string>() == "USAGE"; }));
}

TEST_F(PostgresMCPServerTest, TablesReturnsKnownTables) {
  json result = srv->call_tables("grocery");
  EXPECT_TRUE(result.contains("users"));
  EXPECT_TRUE(result.contains("orders"));
}

TEST_F(PostgresMCPServerTest, TablesHasExpectedFields) {
  json result = srv->call_tables("grocery");
  EXPECT_TRUE(result["users"].contains("kind"));
  EXPECT_TRUE(result["users"].contains("description"));
  EXPECT_TRUE(result["users"].contains("reloptions"));
  EXPECT_TRUE(result["users"].contains("columns"));
  EXPECT_TRUE(result["users"].contains("index_count"));
  EXPECT_TRUE(result["users"].contains("constraint_count"));
  EXPECT_GT(result["users"]["index_count"].get<int>(), 0);
  EXPECT_GT(result["users"]["constraint_count"].get<int>(), 0);
}

// 4.0.0: the structure tools carry no readings at all. Asserted by absence
// rather than trusted, because a field left behind here is exactly what would
// keep the tool wrongly classified per_server in tool_scopes().
TEST_F(PostgresMCPServerTest, TablesCarriesNoStatistics) {
  json result = srv->call_tables("grocery");
  for (const char* f : {"rows", "size", "size_estimate", "seq_scan", "idx_scan",
                        "n_live_tup", "n_dead_tup", "n_mod_since_analyze",
                        "n_ins_since_vacuum", "last_vacuum", "last_analyze",
                        "n_tup_newpage_upd", "last_seq_scan", "n_tup_upd",
                        "n_tup_hot_upd"})
    EXPECT_FALSE(result["users"].contains(f)) << f << " is still on listTables";
}

TEST_F(PostgresMCPServerTest, SearchCarriesNoStatistics) {
  json result = srv->call_search("users");
  ASSERT_TRUE(result.contains("grocery.users")) << result.dump(2);
  for (const char* f : {"rows", "size", "size_estimate", "seq_scan", "idx_scan",
                        "n_live_tup", "n_dead_tup", "last_vacuum", "last_analyze"})
    EXPECT_FALSE(result["grocery.users"].contains(f)) << f << " is still on searchTables";
  // What it does keep: structure, and the privileges that make it findable by
  // grantee name.
  EXPECT_TRUE(result["grocery.users"].contains("columns"));
  EXPECT_TRUE(result["grocery.users"].contains("roles"));
}

TEST_F(PostgresMCPServerTest, TablesColumnsIncludePerColumnIndexCount) {
  json result = srv->call_tables("grocery");
  ASSERT_TRUE(result["users"]["columns"].contains("id"));
  auto& id_col = result["users"]["columns"]["id"];
  EXPECT_TRUE(id_col.contains("description"));
  EXPECT_TRUE(id_col.contains("index_count"));
  EXPECT_GT(id_col["index_count"].get<int>(), 0); // primary key is indexed

  ASSERT_TRUE(result["orders"]["columns"].contains("amount"));
  EXPECT_EQ(result["orders"]["columns"]["amount"]["index_count"].get<int>(), 0); // not indexed
}

TEST_F(PostgresMCPServerTest, TableWithNoIndexesIsIncluded) {
  json result = srv->call_tables("grocery");
  ASSERT_TRUE(result.contains("bare_notes"));
  EXPECT_EQ(result["bare_notes"]["index_count"].get<int>(), 0);
}

// Renamed from TablesUnknownSchemaReturnsEmpty in 4.2.2, because returning
// empty was the defect. A missing schema and an empty one produced the same
// {}, and bloat-and-vacuum-review defaults to "public" -- which several
// databases do not have, so a caller following the default read silence as a
// clean schema.
TEST_F(PostgresMCPServerTest, TablesUnknownSchemaIsNamedNotEmpty) {
  json result = srv->call_tables("does_not_exist_schema");
  ASSERT_TRUE(result.contains("error")) << result.dump(2);
  EXPECT_NE(result["error"].get<std::string>().find("does_not_exist_schema"),
            std::string::npos);
  EXPECT_TRUE(result.contains("hint"));
}

TEST_F(PostgresMCPServerTest, SearchByTableName) {
  json result = srv->call_search("users");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".users") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchByTableDescription) {
  json result = srv->call_search("user account");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".users") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}


TEST_F(PostgresMCPServerTest, SearchResultKeyIncludesSchema) {
  json result = srv->call_search("users");
  for (auto& [key, value] : result.items()) {
    size_t dot_count = 0;
    for (char c : key) {
      if (c == '.') dot_count++;
    }
    EXPECT_EQ(dot_count, 1) << "Key should have exactly one dot: " << key;
  }
}

TEST_F(PostgresMCPServerTest, SearchByColumnName) {
  json result = srv->call_search("user_id");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".orders") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchByColumnDescription) {
  json result = srv->call_search("unique email address");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".users") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchSnakeCaseName) {
  json result = srv->call_search("user account log");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".user_account_log") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, TableReturnsExpectedTopLevelKeys) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result.contains("table"));
  EXPECT_TRUE(result.contains("kind"));
  EXPECT_TRUE(result.contains("description"));
  EXPECT_TRUE(result.contains("reloptions"));
  EXPECT_TRUE(result.contains("columns"));
  EXPECT_TRUE(result.contains("indexes"));
  EXPECT_TRUE(result.contains("constraints"));
  EXPECT_TRUE(result.contains("foreign_keys"));
  EXPECT_TRUE(result.contains("referenced_by"));
  EXPECT_TRUE(result.contains("primary_key"));
  EXPECT_TRUE(result.contains("triggers"));
  EXPECT_TRUE(result.contains("rules"));
  EXPECT_TRUE(result.contains("row_level_security"));
  EXPECT_TRUE(result.contains("policies"));
  EXPECT_TRUE(result.contains("roles"));
}

TEST_F(PostgresMCPServerTest, TableDetailsCarriesNoStatistics) {
  json result = srv->call_table("grocery", "users");
  for (const char* f : {"rows", "size", "indexes_size", "size_estimate",
                        "seq_scan", "idx_scan", "n_live_tup", "n_dead_tup",
                        "n_mod_since_analyze", "n_ins_since_vacuum",
                        "last_vacuum", "last_analyze", "n_tup_newpage_upd",
                        "last_seq_scan", "n_tup_upd", "n_tup_hot_upd"})
    EXPECT_FALSE(result.contains(f)) << f << " is still on tableDetails";

  // Reason 3 of the split: most_common_vals is literal column values, and this
  // is the tool an agent calls most often to inspect structure. It must return
  // none of them.
  ASSERT_TRUE(result["columns"].contains("email"));
  for (const char* f : {"null_frac", "avg_width", "n_distinct",
                        "physical_order_correlation", "most_common_vals",
                        "most_common_freqs"})
    EXPECT_FALSE(result["columns"]["email"].contains(f))
        << f << " is still on a tableDetails column";

  // Index definitions are structure and stay; their scan counters and sizes
  // do not.
  ASSERT_FALSE(result["indexes"].empty());
  for (auto& [name, idx] : result["indexes"].items()) {
    EXPECT_TRUE(idx.contains("definition")) << name;
    EXPECT_FALSE(idx.contains("size")) << name;
    EXPECT_FALSE(idx.contains("index_uses")) << name;
    EXPECT_FALSE(idx.contains("last_use")) << name;
  }
}

TEST_F(PostgresMCPServerTest, TableDetailsSingleColumnPrimaryKey) {
  json result = srv->call_table("grocery", "users");
  ASSERT_TRUE(result["primary_key"].is_array());
  ASSERT_EQ(result["primary_key"].size(), 1u);
  EXPECT_EQ(result["primary_key"][0].get<std::string>(), "id");
}

TEST_F(PostgresMCPServerTest, TableDetailsMultiColumnPrimaryKey) {
  json result = srv->call_table("grocery", "order_tags");
  ASSERT_TRUE(result["primary_key"].is_array());
  ASSERT_EQ(result["primary_key"].size(), 2u);
  EXPECT_EQ(result["primary_key"][0].get<std::string>(), "order_id");
  EXPECT_EQ(result["primary_key"][1].get<std::string>(), "tag");
}

TEST_F(PostgresMCPServerTest, TableDetailsNoPrimaryKeyReturnsEmptyArray) {
  json result = srv->call_table("grocery", "bare_notes");
  ASSERT_TRUE(result["primary_key"].is_array());
  EXPECT_TRUE(result["primary_key"].empty());
}

TEST_F(PostgresMCPServerTest, TableDetailsUsersHasReferencedBy) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result.contains("referenced_by"));
  EXPECT_TRUE(result["referenced_by"].is_object());
  EXPECT_GE(result["referenced_by"].size(), 1u);
  bool found = false;
  for (auto& [key, val] : result["referenced_by"].items()) {
    if (key.rfind("grocery.orders.", 0) == 0) {
      found = true;
      EXPECT_EQ(val["source_table"].get<std::string>(), "grocery.orders");
      EXPECT_TRUE(val.contains("source_columns"));
      EXPECT_TRUE(val.contains("target_columns"));
      EXPECT_TRUE(val.contains("definition"));
    }
  }
  EXPECT_TRUE(found) << "Expected inbound FK from grocery.orders";
}

TEST_F(PostgresMCPServerTest, TableDetailsBareNotesHasEmptyReferencedBy) {
  json result = srv->call_table("grocery", "bare_notes");
  EXPECT_TRUE(result.contains("referenced_by"));
  EXPECT_TRUE(result["referenced_by"].is_object());
  EXPECT_TRUE(result["referenced_by"].empty());
}

TEST_F(PostgresMCPServerTest, CheckKeyTrueForExistingSingleKey) {
  json result = srv->call_check_key("grocery", "users", json::array({1}));
  EXPECT_EQ(result["exists"].get<bool>(), true);
}

TEST_F(PostgresMCPServerTest, CheckKeyFalseForMissingSingleKey) {
  json result = srv->call_check_key("grocery", "users", json::array({999}));
  EXPECT_EQ(result["exists"].get<bool>(), false);
}

TEST_F(PostgresMCPServerTest, CheckKeyTrueForExistingCompositeKey) {
  json result = srv->call_check_key("grocery", "order_tags", json::array({1, "organic"}));
  EXPECT_EQ(result["exists"].get<bool>(), true);
}

TEST_F(PostgresMCPServerTest, CheckKeyFalseForMissingCompositeKey) {
  json result = srv->call_check_key("grocery", "order_tags", json::array({1, "missing"}));
  EXPECT_EQ(result["exists"].get<bool>(), false);
}

TEST_F(PostgresMCPServerTest, CheckKeyThrowsForNoPrimaryKey) {
  EXPECT_THROW(srv->call_check_key("grocery", "bare_notes", json::array({"x"})), std::exception);
}

TEST_F(PostgresMCPServerTest, CheckKeyThrowsForWrongValueCount) {
  EXPECT_THROW(srv->call_check_key("grocery", "users", json::array({1, 2})), std::exception);
}

TEST_F(PostgresMCPServerTest, CheckKeyThrowsForTypeMismatch) {
  EXPECT_THROW(srv->call_check_key("grocery", "users", json::array({"not-an-int"})), std::exception);
}

TEST_F(PostgresMCPServerTest, CheckKeyTrueForExistingUUIDKey) {
  json result = srv->call_check_key("grocery", "product_refs",
    json::array({"550e8400-e29b-41d4-a716-446655440000"}));
  EXPECT_EQ(result["exists"].get<bool>(), true);
}

TEST_F(PostgresMCPServerTest, CheckKeyFalseForMissingUUIDKey) {
  json result = srv->call_check_key("grocery", "product_refs",
    json::array({"00000000-0000-0000-0000-000000000000"}));
  EXPECT_EQ(result["exists"].get<bool>(), false);
}

TEST_F(PostgresMCPServerTest, CheckKeyThrowsForInvalidUUIDFormat) {
  EXPECT_THROW(srv->call_check_key("grocery", "product_refs",
    json::array({"not-a-uuid"})), std::exception);
}

TEST_F(PostgresMCPServerTest, CheckKeyAcceptsStringForCustomEnumKey) {
  json result = srv->call_check_key("grocery", "role_settings", json::array({"admin"}));
  EXPECT_EQ(result["exists"].get<bool>(), true);
}

TEST_F(PostgresMCPServerTest, CheckKeyThrowsNonStringForCustomEnumKey) {
  EXPECT_THROW(srv->call_check_key("grocery", "role_settings", json::array({42})), std::exception);
}

TEST_F(PostgresMCPServerTest, TableColumnsIncludeDefaultWhenPresent) {
  json result = srv->call_table("grocery", "user_account_log");
  EXPECT_EQ(result["columns"]["logged_at"]["default"].get<std::string>(), "now()");
}

TEST_F(PostgresMCPServerTest, TableColumnsHaveNoDefaultWhenAbsent) {
  json result = srv->call_table("grocery", "users");
  EXPECT_FALSE(result["columns"]["name"].contains("default"));
}

// 4.0.0 split this one test across the three tiers it now spans: the
// definition stayed on tableDetails, the scan count went to tableStats, and
// the size to tableSize.
TEST_F(PostgresMCPServerTest, TableIndexesHaveSizeField) {
  json structure = srv->call_table("grocery", "users");
  EXPECT_FALSE(structure["indexes"].empty());
  for (auto& [idx_name, idx_obj] : structure["indexes"].items())
    EXPECT_TRUE(idx_obj.contains("definition")) << idx_name;

  json stats = srv->call_table_stats("grocery", "users");
  for (auto& [idx_name, idx_obj] : stats["indexes"].items())
    EXPECT_TRUE(idx_obj.contains("index_uses")) << idx_name;

  json sizes = srv->call_table_size("grocery", "users");
  EXPECT_FALSE(sizes["indexes"].empty());
  for (auto& [idx_name, sz] : sizes["indexes"].items())
    EXPECT_TRUE(sz.is_number()) << "Index " << idx_name << " missing size";

  // Every index the structure tool names is measured and counted, so a caller
  // can join the three payloads on the index name without gaps.
  EXPECT_EQ(structure["indexes"].size(), sizes["indexes"].size());
  EXPECT_EQ(structure["indexes"].size(), stats["indexes"].size());
}

TEST_F(PostgresMCPServerTest, TableColumnsHaveTypeInfo) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result["columns"].contains("name"));
  EXPECT_TRUE(result["columns"]["name"].contains("type"));
  EXPECT_TRUE(result["columns"]["name"].contains("format_type"));
  EXPECT_TRUE(result["columns"]["name"].contains("not_null"));
}

TEST_F(PostgresMCPServerTest, TableColumnsIncludeStatsForAnalyzedTable) {
  // The histograms answer the same question they always did; 4.0.0 moved which
  // tool asks it.
  json result = srv->call_table_stats("grocery", "users");
  EXPECT_TRUE(result["columns"]["name"].contains("null_frac"));
  EXPECT_TRUE(result["columns"]["name"].contains("avg_width"));
  EXPECT_TRUE(result["columns"]["name"].contains("n_distinct"));
}

TEST_F(PostgresMCPServerTest, TableWorksWhenUnanalyzed) {
  json result = srv->call_table("grocery", "bare_notes");
  EXPECT_FALSE(result.empty());
  EXPECT_TRUE(result.contains("columns"));
  EXPECT_TRUE(result["columns"].contains("note"));
}

TEST_F(PostgresMCPServerTest, TableForeignKeyIsSeparateFromConstraints) {
  json result = srv->call_table("grocery", "orders");
  EXPECT_FALSE(result["foreign_keys"].empty());

  for (auto& [fk_name, fk_obj] : result["foreign_keys"].items()) {
    EXPECT_TRUE(fk_obj.contains("target_table"));
  }

  bool has_fk_in_constraints = false;
  for (auto& [con_name, con_obj] : result["constraints"].items()) {
    std::string def = con_obj["definition"].get<std::string>();
    if (def.find("REFERENCES") != std::string::npos) {
      has_fk_in_constraints = true;
      break;
    }
  }
  EXPECT_FALSE(has_fk_in_constraints) << "Foreign keys should not appear in constraints";
}

TEST_F(PostgresMCPServerTest, SearchTablesByGranteeRoleName) {
  json result = srv->call_search("tomato");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".users") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchTablesNoResultForUnassignedRole) {
  json result = srv->call_search("carrot");
  EXPECT_TRUE(result.empty() || result.is_null());
}

TEST_F(PostgresMCPServerTest, SearchTablesBySchemaName) {
  json result = srv->call_search("grocery");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.substr(0, 8) == "grocery.") { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchTablesResultIncludesRoles) {
  json result = srv->call_search("users");
  for (auto& [key, value] : result.items()) {
    if (key.find(".users") != std::string::npos) {
      ASSERT_TRUE(value.contains("roles"));
      EXPECT_TRUE(value["roles"].is_object());
      ASSERT_TRUE(value["roles"].contains("PUBLIC"));
      auto& privs = value["roles"]["PUBLIC"];
      EXPECT_TRUE(std::any_of(privs.begin(), privs.end(),
        [](const json& p) { return p.get<std::string>() == "SELECT"; }));
      return;
    }
  }
  FAIL() << "users table not found in search results";
}

// --- listFunctions tests ---

TEST_F(PostgresMCPServerTest, FunctionsReturnsBothFunctions) {
  json result = srv->call_functions("grocery");
  EXPECT_TRUE(result.is_object());
  bool has_log_user_action = false;
  bool has_get_user_count = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("log_user_action") != std::string::npos) has_log_user_action = true;
    if (key.find("get_user_count")  != std::string::npos) has_get_user_count = true;
  }
  EXPECT_TRUE(has_log_user_action);
  EXPECT_TRUE(has_get_user_count);
}

TEST_F(PostgresMCPServerTest, FunctionsExcludesAggregatesAndWindow) {
  json result = srv->call_functions("grocery");
  for (auto& [key, value] : result.items()) {
    EXPECT_TRUE(value.contains("kind"));
    std::string kind = value["kind"].get<std::string>();
    EXPECT_TRUE(kind == "function" || kind == "procedure");
  }
}

TEST_F(PostgresMCPServerTest, FunctionHasExpectedFields) {
  json result = srv->call_functions("grocery");
  json func_entry;
  for (auto& [key, value] : result.items()) {
    if (key.find("get_user_count") != std::string::npos) {
      func_entry = value;
      break;
    }
  }
  ASSERT_FALSE(func_entry.is_null());
  EXPECT_TRUE(func_entry.contains("kind"));
  EXPECT_TRUE(func_entry.contains("language"));
  EXPECT_TRUE(func_entry.contains("return_type"));
  EXPECT_TRUE(func_entry.contains("arguments"));
  EXPECT_EQ(func_entry["kind"].get<std::string>(), "function");
  EXPECT_EQ(func_entry["language"].get<std::string>(), "sql");
}

// --- functionDetails tests ---

TEST_F(PostgresMCPServerTest, FunctionDetailsIncludesSource) {
  json result = srv->call_function_detail("grocery", "get_user_count");
  EXPECT_TRUE(result.is_object());
  EXPECT_FALSE(result.empty());
  for (auto& [key, value] : result.items()) {
    EXPECT_TRUE(value.contains("source"));
    EXPECT_TRUE(value.contains("definition"));
    EXPECT_FALSE(value["source"].get<std::string>().empty());
  }
}

TEST_F(PostgresMCPServerTest, FunctionDetailsShowsTriggerUsage) {
  json result = srv->call_function_detail("grocery", "log_user_action");
  EXPECT_TRUE(result.is_object());
  EXPECT_FALSE(result.empty());
  for (auto& [key, value] : result.items()) {
    EXPECT_TRUE(value.contains("used_in_triggers"));
    EXPECT_FALSE(value["used_in_triggers"].is_null());
    EXPECT_TRUE(value["used_in_triggers"].is_array());
    EXPECT_GE(value["used_in_triggers"].size(), 1u);
  }
}

// --- searchFunctions tests ---

TEST_F(PostgresMCPServerTest, SearchFunctionsByName) {
  json result = srv->call_search_functions("user count");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("get_user_count") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchFunctionsBySource) {
  json result = srv->call_search_functions("COUNT");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("get_user_count") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchFunctionsByTriggerName) {
  json result = srv->call_search_functions("audit");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("log_user_action") != std::string::npos) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

// PostgreSQL's own functions were 97-99% of a typical answer, and enough of
// them pushed one past what a client accepts -- losing the database's own
// functions with the built-ins that buried them.
TEST_F(PostgresMCPServerTest, SearchFunctionsLeavesOutPostgresOwnUnlessAsked) {
  auto system_hits = [](const json& r) {
    size_t n = 0;
    for (auto& [k, v] : r.items()) {
      (void)v;
      if (k.rfind("pg_catalog.", 0) == 0 || k.rfind("information_schema.", 0) == 0) n++;
    }
    return n;
  };
  EXPECT_EQ(system_hits(srv->call_search_functions("count")), 0u);
  EXPECT_GT(system_hits(srv->call_search_functions("count", "", true)), 0u);
  // Naming a system schema is asking for its functions.
  EXPECT_GT(system_hits(srv->call_search_functions("count", "pg_catalog", false)), 0u);

  json grocery = srv->call_search_functions("count", "grocery", false);
  ASSERT_FALSE(grocery.empty()) << grocery.dump(2);
  for (auto& [k, v] : grocery.items()) {
    (void)v;
    EXPECT_EQ(k.rfind("grocery.", 0), 0u) << k;
  }
  json gone = srv->call_search_functions("count", "no_such_schema_here", false);
  ASSERT_TRUE(gone.contains("error")) << gone.dump(2);
}

// --- tableDetails trigger enhancement test ---

TEST_F(PostgresMCPServerTest, TableDetailsIncludesTriggers) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result.contains("triggers"));
  EXPECT_TRUE(result["triggers"].is_object());
  EXPECT_TRUE(result["triggers"].contains("trg_user_audit"));
  auto& trig = result["triggers"]["trg_user_audit"];
  EXPECT_TRUE(trig.contains("timing"));
  EXPECT_TRUE(trig.contains("events"));
  EXPECT_TRUE(trig.contains("function"));
  EXPECT_TRUE(trig.contains("when"));
  EXPECT_EQ(trig["timing"].get<std::string>(), "AFTER");
  EXPECT_NE(trig["events"].get<std::string>().find("INSERT"), std::string::npos);
  EXPECT_TRUE(trig["when"].is_null());
  EXPECT_TRUE(result["triggers"].contains("trg_user_audit_conditional"));
  auto& cond = result["triggers"]["trg_user_audit_conditional"];
  EXPECT_TRUE(cond["when"].is_string());
  EXPECT_FALSE(cond["when"].get<std::string>().empty());
}

TEST_F(PostgresMCPServerTest, TableDetailsIncludesRowLevelSecurityAndPolicies) {
  json result = srv->call_table("grocery", "orders");
  ASSERT_TRUE(result.contains("row_level_security"));
  EXPECT_TRUE(result["row_level_security"]["enabled"].get<bool>());
  EXPECT_FALSE(result["row_level_security"]["forced"].get<bool>());

  ASSERT_TRUE(result.contains("policies"));
  ASSERT_TRUE(result["policies"].contains("orders_owner_only"));
  auto& pol = result["policies"]["orders_owner_only"];
  EXPECT_EQ(pol["command"].get<std::string>(), "SELECT");
  EXPECT_TRUE(pol["permissive"].get<bool>());
  ASSERT_TRUE(pol["roles"].is_array());
  EXPECT_EQ(pol["roles"][0].get<std::string>(), "PUBLIC");
  EXPECT_NE(pol["using"].get<std::string>().find("user_id"), std::string::npos);
  EXPECT_TRUE(pol["with_check"].is_null());
}

TEST_F(PostgresMCPServerTest, TableDetailsNoRLSReturnsDisabledAndEmptyPolicies) {
  json result = srv->call_table("grocery", "users");
  ASSERT_TRUE(result.contains("row_level_security"));
  EXPECT_FALSE(result["row_level_security"]["enabled"].get<bool>());
  EXPECT_FALSE(result["row_level_security"]["forced"].get<bool>());
  EXPECT_TRUE(result["policies"].empty());
}

// --- view / materialized view tests ---

TEST_F(PostgresMCPServerTest, SchemasContainsView) {
  json result = srv->call_schemas();
  auto tables = result["grocery"]["tables"];
  std::vector<std::string> names(tables.begin(), tables.end());
  EXPECT_NE(std::find(names.begin(), names.end(), "active_users"), names.end());
}

TEST_F(PostgresMCPServerTest, SchemasContainsMaterializedView) {
  json result = srv->call_schemas();
  auto tables = result["grocery"]["tables"];
  std::vector<std::string> names(tables.begin(), tables.end());
  EXPECT_NE(std::find(names.begin(), names.end(), "user_stats"), names.end());
}

TEST_F(PostgresMCPServerTest, TablesContainsViewAndMV) {
  json result = srv->call_tables("grocery");
  EXPECT_TRUE(result.contains("active_users"));
  EXPECT_TRUE(result.contains("user_stats"));
}

TEST_F(PostgresMCPServerTest, TablesViewHasKindField) {
  json result = srv->call_tables("grocery");
  ASSERT_TRUE(result.contains("active_users"));
  EXPECT_EQ(result["active_users"]["kind"].get<std::string>(), "view");
}

TEST_F(PostgresMCPServerTest, TablesMVHasKindField) {
  json result = srv->call_tables("grocery");
  ASSERT_TRUE(result.contains("user_stats"));
  EXPECT_EQ(result["user_stats"]["kind"].get<std::string>(), "materialized view");
}

TEST_F(PostgresMCPServerTest, TableDetailsWorksForView) {
  json result = srv->call_table("grocery", "active_users");
  EXPECT_FALSE(result.empty());
  EXPECT_TRUE(result.contains("columns"));
  EXPECT_TRUE(result.contains("definition"));
  EXPECT_FALSE(result["definition"].is_null());
  EXPECT_FALSE(result["definition"].get<std::string>().empty());
}

TEST_F(PostgresMCPServerTest, TableDetailsWorksForMV) {
  json result = srv->call_table("grocery", "user_stats");
  EXPECT_FALSE(result.empty());
  EXPECT_TRUE(result.contains("columns"));
  EXPECT_TRUE(result.contains("definition"));
  EXPECT_FALSE(result["definition"].is_null());
  EXPECT_FALSE(result["definition"].get<std::string>().empty());
  EXPECT_FALSE(result["indexes"].empty());
}

// --- listEnums tests ---

TEST_F(PostgresMCPServerTest, EnumsReturnsKnownEnum) {
  json result = srv->call_enums("grocery");
  EXPECT_TRUE(result.is_object());
  EXPECT_TRUE(result.contains("order_status"));
  EXPECT_TRUE(result.contains("user_role"));
}

TEST_F(PostgresMCPServerTest, EnumsHasExpectedFields) {
  json result = srv->call_enums("grocery");
  ASSERT_TRUE(result.contains("order_status"));
  EXPECT_TRUE(result["order_status"].contains("description"));
  EXPECT_TRUE(result["order_status"].contains("values"));
  EXPECT_TRUE(result["order_status"]["values"].is_array());
  EXPECT_EQ(result["order_status"]["description"].get<std::string>(), "status of a customer order");
}

TEST_F(PostgresMCPServerTest, EnumsValuesAreOrdered) {
  json result = srv->call_enums("grocery");
  auto values = result["order_status"]["values"];
  ASSERT_GE(values.size(), 5u);
  EXPECT_EQ(values[0].get<std::string>(), "pending");
  EXPECT_EQ(values[2].get<std::string>(), "shipped");
  EXPECT_EQ(values[4].get<std::string>(), "cancelled");
}

TEST_F(PostgresMCPServerTest, EnumsUnknownSchemaReturnsEmpty) {
  json result = srv->call_enums("does_not_exist_schema");
  EXPECT_TRUE(result.empty() || result.is_null());
}

// --- enumDetails tests ---

TEST_F(PostgresMCPServerTest, EnumDetailsHasValuesAndDescription) {
  json result = srv->call_enum_detail("grocery", "order_status");
  EXPECT_FALSE(result.empty());
  EXPECT_TRUE(result.contains("description"));
  EXPECT_TRUE(result.contains("values"));
  EXPECT_TRUE(result["values"].is_array());
  EXPECT_EQ(result["description"].get<std::string>(), "status of a customer order");
}

TEST_F(PostgresMCPServerTest, EnumDetailsHasUsedByColumns) {
  json result = srv->call_enum_detail("grocery", "order_status");
  EXPECT_TRUE(result.contains("used_by_columns"));
  EXPECT_TRUE(result["used_by_columns"].is_array());
  EXPECT_GE(result["used_by_columns"].size(), 1u);
  bool found_orders = false;
  for (auto& col : result["used_by_columns"]) {
    if (col["table"].get<std::string>().find("orders") != std::string::npos) {
      found_orders = true;
      break;
    }
  }
  EXPECT_TRUE(found_orders);
}

TEST_F(PostgresMCPServerTest, EnumDetailsUnusedEnumHasEmptyUsedByColumns) {
  json result = srv->call_enum_detail("grocery", "unused_enum");
  EXPECT_TRUE(result.contains("used_by_columns"));
  EXPECT_TRUE(result["used_by_columns"].is_array());
  EXPECT_EQ(result["used_by_columns"].size(), 0u);
}

TEST_F(PostgresMCPServerTest, EnumDetailsNotFound) {
  json result = srv->call_enum_detail("grocery", "nonexistent_enum");
  EXPECT_TRUE(result.empty() || result.is_null());
}

// --- searchEnums tests ---

TEST_F(PostgresMCPServerTest, SearchEnumsByName) {
  json result = srv->call_search_enums("order status");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("order_status") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchEnumsByValue) {
  json result = srv->call_search_enums("shipped");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("order_status") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchEnumsByDescription) {
  json result = srv->call_search_enums("customer order");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find("order_status") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchEnumsResultKeyIncludesSchema) {
  json result = srv->call_search_enums("order status");
  for (auto& [key, value] : result.items()) {
    size_t dot_count = 0;
    for (char c : key) { if (c == '.') dot_count++; }
    EXPECT_EQ(dot_count, 1) << "Key should have exactly one dot: " << key;
  }
}

// --- roles in tableDetails and functionDetails ---

TEST_F(PostgresMCPServerTest, TableDetailsHasRolesField) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result.contains("roles"));
  EXPECT_TRUE(result["roles"].is_object());
}

TEST_F(PostgresMCPServerTest, TableDetailsRolesShowsGrantedPrivilege) {
  json result = srv->call_table("grocery", "users");
  ASSERT_TRUE(result.contains("roles"));
  ASSERT_TRUE(result["roles"].contains("PUBLIC"));
  auto& privs = result["roles"]["PUBLIC"];
  EXPECT_TRUE(std::any_of(privs.begin(), privs.end(),
    [](const json& p) { return p.get<std::string>() == "SELECT"; }));
}

TEST_F(PostgresMCPServerTest, TableDetailsNoGrantsReturnsEmptyRoles) {
  json result = srv->call_table("grocery", "bare_notes");
  EXPECT_TRUE(result.contains("roles"));
  EXPECT_TRUE(result["roles"].is_object());
  EXPECT_TRUE(result["roles"].empty());
}

TEST_F(PostgresMCPServerTest, FunctionDetailsHasRolesField) {
  json result = srv->call_function_detail("grocery", "get_user_count");
  EXPECT_FALSE(result.empty());
  for (auto& [key, value] : result.items()) {
    EXPECT_TRUE(value.contains("roles"));
    EXPECT_TRUE(value["roles"].is_object());
  }
}

TEST_F(PostgresMCPServerTest, FunctionDetailsRolesShowsGrantedPrivilege) {
  json result = srv->call_function_detail("grocery", "get_user_count");
  EXPECT_FALSE(result.empty());
  for (auto& [key, value] : result.items()) {
    ASSERT_TRUE(value["roles"].contains("PUBLIC"));
    auto& privs = value["roles"]["PUBLIC"];
    EXPECT_TRUE(std::any_of(privs.begin(), privs.end(),
      [](const json& p) { return p.get<std::string>() == "EXECUTE"; }));
  }
}

TEST_F(PostgresMCPServerTest, FunctionDetailsNoGrantsReturnsEmptyRoles) {
  json result = srv->call_function_detail("grocery", "log_user_action");
  EXPECT_FALSE(result.empty());
  for (auto& [key, value] : result.items()) {
    EXPECT_TRUE(value.contains("roles"));
    EXPECT_TRUE(value["roles"].is_object());
    EXPECT_TRUE(value["roles"].empty());
  }
}

// --- searchTables via enum types ---

TEST_F(PostgresMCPServerTest, SearchTablesByEnumValue) {
  json result = srv->call_search("shipped");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".orders") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchTablesByEnumName) {
  json result = srv->call_search("order status");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".orders") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, SearchTablesByEnumDescription) {
  json result = srv->call_search("customer order");
  bool found = false;
  for (auto& [key, value] : result.items()) {
    if (key.find(".orders") != std::string::npos) { found = true; break; }
  }
  EXPECT_TRUE(found);
}

// --- serverSettings ---

TEST_F(PostgresMCPServerTest, ServerSettingsReturnsCategoriesWithSettings) {
  json result = srv->call_server_settings();
  EXPECT_TRUE(result.is_object());
  EXPECT_GT(result.size(), 0u);
  for (auto& [cat, settings] : result.items()) {
    EXPECT_TRUE(settings.is_object());
    for (auto& [name, s] : settings.items()) {
      EXPECT_TRUE(s.contains("setting"));
      EXPECT_TRUE(s.contains("short_desc"));
      EXPECT_TRUE(s.contains("context"));
      EXPECT_TRUE(s.contains("vartype"));
      EXPECT_TRUE(s.contains("source"));
      EXPECT_TRUE(s.contains("pending_restart"));
    }
    break; // checking one category is enough
  }
}

// --- connection setup (application_name, read-only session) ---

// The read-only guarantee is per transaction, not per session. It used to be a
// session GUC set once at startup, which a transaction-pooling PgBouncer
// silently discarded (server_reset_query=DISCARD ALL) -- leaving every call
// after the first running unguarded. These tests assert the transaction-scoped
// mechanism that replaced it.
TEST_F(PostgresMCPServerTest, QueriesRunInAReadOnlyTransaction) {
  json result = srv->call_server_settings();
  bool found = false;
  for (auto& [category, settings] : result.items()) {
    if (settings.contains("transaction_read_only")) {
      EXPECT_EQ(settings["transaction_read_only"]["setting"].get<std::string>(), "on");
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

// The regression test for the pooler defect: a write must actually fail, not
// merely be discouraged by a setting we hope survived.
TEST_F(PostgresMCPServerTest, ReadOnlyTransactionRejectsWrites) {
  pglicht::ConnConfig cfg;
  cfg.name = "test";
  cfg.conninfo = test_url;
  Session sess{cfg};
  try {
    sess.txn().exec("CREATE TABLE grocery.should_not_exist(i int)");
    FAIL() << "a write succeeded inside a read-only transaction";
  } catch (const pqxx::sql_error& e) {
    EXPECT_EQ(e.sqlstate(), "25006");   // read_only_sql_transaction
  }
}

// Reproduces the pooler defect directly. A transaction-mode PgBouncer runs
// server_reset_query = DISCARD ALL when it returns a server connection to the
// pool, which wipes session state. The old design set
// default_transaction_read_only once at startup and committed, so behind such a
// pooler it was discarded and every subsequent call ran unguarded. The
// transaction-scoped replacement is immune because it re-establishes the
// guarantee inside each transaction.
TEST_F(PostgresMCPServerTest, ReadOnlyGuaranteeSurvivesPoolerSessionReset) {
  pqxx::connection c(test_url);
  {
    pqxx::nontransaction n(c);
    n.exec("SET default_transaction_read_only = on");   // what the old code did
  }
  {
    pqxx::nontransaction n(c);
    n.exec("DISCARD ALL");                              // what the pooler does
  }
  {
    pqxx::nontransaction n(c);
    pqxx::result r = n.exec("SHOW default_transaction_read_only");
    // The old guard is gone -- this is the bug, reproduced.
    EXPECT_EQ(r[0][0].as<std::string>(), "off");
  }

  // A Session is read-only regardless of any prior session state.
  pglicht::ConnConfig cfg;
  cfg.name = "test";
  cfg.conninfo = test_url;
  Session sess{cfg};
  pqxx::result r = sess.txn().exec("SHOW transaction_read_only");
  EXPECT_EQ(r[0][0].as<std::string>(), "on");
}

TEST_F(PostgresMCPServerTest, ConnectionSetsApplicationNameWithVersion) {
  // Connections are opened per call and closed after, so the server's backend
  // cannot be observed from another session. Read the GUC from inside the
  // server's own transaction instead.
  json result = srv->call_server_settings();
  bool found = false;
  for (auto& [category, settings] : result.items()) {
    if (settings.contains("application_name")) {
      std::string app_name = settings["application_name"]["setting"].get<std::string>();
      EXPECT_EQ(app_name.rfind("pg-licht-cpp/", 0), 0u);
      EXPECT_GT(app_name.size(), std::string("pg-licht-cpp/").size());
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

// --- listTypes / typeDetails ---

TEST_F(PostgresMCPServerTest, ListTypesReturnsCompositeType) {
  json result = srv->call_types("grocery");
  ASSERT_TRUE(result.contains("address"));
  auto& addr = result["address"];
  EXPECT_EQ(addr["kind"].get<std::string>(), "composite");
  EXPECT_EQ(addr["description"].get<std::string>(), "postal address components");
  ASSERT_TRUE(addr["attributes"].is_array());
  EXPECT_EQ(addr["attributes"].size(), 3u);
  EXPECT_EQ(addr["attributes"][0]["name"].get<std::string>(), "street");
}

TEST_F(PostgresMCPServerTest, ListTypesReturnsDomain) {
  json result = srv->call_types("grocery");
  ASSERT_TRUE(result.contains("positive_amount"));
  auto& amt = result["positive_amount"];
  EXPECT_EQ(amt["kind"].get<std::string>(), "domain");
  EXPECT_TRUE(amt["not_null"].get<bool>());
  EXPECT_NE(amt["base_type"].get<std::string>().find("numeric"), std::string::npos);
  ASSERT_TRUE(amt["constraints"].is_array());
  EXPECT_GT(amt["constraints"].size(), 0u);
}

TEST_F(PostgresMCPServerTest, ListTypesExcludesTableRowTypesAndEnums) {
  json result = srv->call_types("grocery");
  EXPECT_FALSE(result.contains("users"));
  EXPECT_FALSE(result.contains("order_status"));
}

TEST_F(PostgresMCPServerTest, TypeDetailsCompositeIncludesUsedByColumns) {
  json result = srv->call_type_detail("grocery", "address");
  ASSERT_TRUE(result.contains("used_by_columns"));
  bool found = false;
  for (auto& col : result["used_by_columns"]) {
    if (col["column"].get<std::string>() == "home_address") { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, TypeDetailsDomainIncludesUsedByColumns) {
  json result = srv->call_type_detail("grocery", "positive_amount");
  ASSERT_TRUE(result.contains("used_by_columns"));
  bool found = false;
  for (auto& col : result["used_by_columns"]) {
    if (col["column"].get<std::string>() == "price") { found = true; break; }
  }
  EXPECT_TRUE(found);
}

TEST_F(PostgresMCPServerTest, TypeDetailsNotFoundReturnsEmpty) {
  json result = srv->call_type_detail("grocery", "does_not_exist");
  EXPECT_TRUE(result.empty());
}

// --- listRoles ---

TEST_F(PostgresMCPServerTest, ListRolesReturnsGroupAndLoginRoles) {
  json result = srv->call_roles();
  ASSERT_TRUE(result.contains("tomato"));
  EXPECT_EQ(result["tomato"]["kind"].get<std::string>(), "group");
  ASSERT_TRUE(result.contains("carrot"));
  EXPECT_EQ(result["carrot"]["kind"].get<std::string>(), "login");
}

TEST_F(PostgresMCPServerTest, ListRolesReturnsMembership) {
  json result = srv->call_roles();
  ASSERT_TRUE(result.contains("carrot"));
  auto& member_of = result["carrot"]["member_of"];
  ASSERT_TRUE(member_of.is_array());
  std::vector<std::string> groups(member_of.begin(), member_of.end());
  EXPECT_NE(std::find(groups.begin(), groups.end(), "tomato"), groups.end());
}

TEST_F(PostgresMCPServerTest, ListRolesHasAttributeFields) {
  json result = srv->call_roles();
  ASSERT_TRUE(result.contains("tomato"));
  auto& r = result["tomato"];
  EXPECT_TRUE(r.contains("superuser"));
  EXPECT_TRUE(r.contains("create_role"));
  EXPECT_TRUE(r.contains("create_db"));
  EXPECT_TRUE(r.contains("replication"));
  EXPECT_TRUE(r.contains("bypass_rls"));
  EXPECT_TRUE(r.contains("connection_limit"));
}

// --- listForeignTables / listForeignServers ---

TEST_F(PostgresMCPServerTest, ListForeignServersReturnsServerWithOptions) {
  json result = srv->call_foreign_servers();
  ASSERT_TRUE(result.contains("grocery_remote"));
  auto& srv_entry = result["grocery_remote"];
  EXPECT_EQ(srv_entry["fdw"].get<std::string>(), "postgres_fdw");
  ASSERT_TRUE(srv_entry["options"].is_array());
  std::vector<std::string> opts(srv_entry["options"].begin(), srv_entry["options"].end());
  EXPECT_NE(std::find(opts.begin(), opts.end(), "host=localhost"), opts.end());
}

TEST_F(PostgresMCPServerTest, ListForeignServersNeverExposesCredentials) {
  json result = srv->call_foreign_servers();
  std::string dumped = result.dump();
  EXPECT_EQ(dumped.find("password"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, ListForeignTablesReturnsTableWithServerAndColumns) {
  json result = srv->call_foreign_tables("grocery");
  ASSERT_TRUE(result.contains("remote_orders"));
  auto& ft = result["remote_orders"];
  EXPECT_EQ(ft["server"].get<std::string>(), "grocery_remote");
  EXPECT_EQ(ft["fdw"].get<std::string>(), "postgres_fdw");
  EXPECT_EQ(ft["description"].get<std::string>(), "orders mirrored from a remote system");
  ASSERT_TRUE(ft["columns"].contains("id"));
  ASSERT_TRUE(ft["columns"].contains("amount"));
}

TEST_F(PostgresMCPServerTest, ListForeignTablesUnknownSchemaReturnsEmpty) {
  json result = srv->call_foreign_tables("does_not_exist");
  EXPECT_TRUE(result.empty());
}

// --- listTablespaces ---

TEST_F(PostgresMCPServerTest, ListTablespacesReturnsDefaultTablespace) {
  json result = srv->call_tablespaces();
  ASSERT_TRUE(result.contains("pg_default"));
  EXPECT_TRUE(result["pg_default"].contains("owner"));
  EXPECT_TRUE(result["pg_default"].contains("location"));
}

// --- listCollations ---

TEST_F(PostgresMCPServerTest, ListCollationsReturnsCustomCollation) {
  json result = srv->call_collations("grocery");
  ASSERT_TRUE(result.contains("case_sensitive_c"));
  auto& coll = result["case_sensitive_c"];
  EXPECT_EQ(coll["provider"].get<std::string>(), "libc");
  EXPECT_EQ(coll["description"].get<std::string>(), "byte-order comparison, copied from C");
}

// --- listEventTriggers ---

TEST_F(PostgresMCPServerTest, ListEventTriggersReturnsEnabledTrigger) {
  json result = srv->call_event_triggers();
  ASSERT_TRUE(result.contains("grocery_ddl_audit"));
  auto& evt = result["grocery_ddl_audit"];
  EXPECT_EQ(evt["event"].get<std::string>(), "ddl_command_end");
  EXPECT_TRUE(evt["enabled"].get<bool>());
  EXPECT_EQ(evt["description"].get<std::string>(), "audits DDL changes");
  EXPECT_NE(evt["function"].get<std::string>().find("probe_event_trigger_fn"), std::string::npos);
}

// --- listPublications ---

TEST_F(PostgresMCPServerTest, ListPublicationsReturnsPublicationWithTable) {
  json result = srv->call_publications();
  ASSERT_TRUE(result.contains("grocery_users_pub"));
  auto& pub = result["grocery_users_pub"];
  EXPECT_FALSE(pub["all_tables"].get<bool>());
  ASSERT_TRUE(pub["tables"].is_array());
  std::vector<std::string> tables(pub["tables"].begin(), pub["tables"].end());
  EXPECT_NE(std::find(tables.begin(), tables.end(), "grocery.users"), tables.end());
}

// --- listSubscriptions ---

TEST_F(PostgresMCPServerTest, ListSubscriptionsReturnsEmptyWhenNoneExist) {
  json result = srv->call_subscriptions();
  EXPECT_TRUE(result.empty());
}

// --- listTypes range support ---

TEST_F(PostgresMCPServerTest, ListTypesReturnsRangeType) {
  json result = srv->call_types("grocery");
  ASSERT_TRUE(result.contains("price_range"));
  auto& pr = result["price_range"];
  EXPECT_EQ(pr["kind"].get<std::string>(), "range");
  EXPECT_EQ(pr["subtype"].get<std::string>(), "numeric");
  ASSERT_TRUE(pr["multirange_type"].is_string());
  EXPECT_FALSE(pr["multirange_type"].get<std::string>().empty());
}

TEST_F(PostgresMCPServerTest, ListTypesExcludesMultirangeCompanion) {
  json result = srv->call_types("grocery");
  json price_range = result["price_range"];
  std::string multirange_name = price_range["multirange_type"].get<std::string>();
  // strip schema qualification if present
  auto dot = multirange_name.find('.');
  if (dot != std::string::npos) multirange_name = multirange_name.substr(dot + 1);
  EXPECT_FALSE(result.contains(multirange_name));
}

// --- tableDetails rules ---

TEST_F(PostgresMCPServerTest, TableDetailsIncludesRules) {
  json result = srv->call_table("grocery", "bare_notes");
  ASSERT_TRUE(result.contains("rules"));
  ASSERT_TRUE(result["rules"].contains("protect_bare_notes"));
  auto& rule = result["rules"]["protect_bare_notes"];
  EXPECT_EQ(rule["event"].get<std::string>(), "DELETE");
  EXPECT_TRUE(rule["instead"].get<bool>());
  EXPECT_NE(rule["definition"].get<std::string>().find("INSTEAD"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, TableDetailsNoRulesReturnsEmpty) {
  json result = srv->call_table("grocery", "users");
  EXPECT_TRUE(result["rules"].empty());
}

// --- tableDetails TOAST info ---

TEST_F(PostgresMCPServerTest, TableDetailsIncludesToastInfoWhenPresent) {
  json result = srv->call_table("grocery", "users"); // has VARCHAR columns
  ASSERT_TRUE(result.contains("toast"));
  ASSERT_FALSE(result["toast"].is_null());
  // The name is a catalog fact and stays; the sizes are measured and moved to
  // tableSize in 4.0.0. What this tool still answers is "does this table store
  // anything out of line at all".
  EXPECT_TRUE(result["toast"]["name"].get<std::string>().rfind("pg_toast", 0) == 0);
  EXPECT_FALSE(result["toast"].contains("size"));
  EXPECT_FALSE(result["toast"].contains("index_size"));
}

TEST_F(PostgresMCPServerTest, TableDetailsToastIsNullWhenNoToastableColumns) {
  json result = srv->call_table("grocery", "role_settings"); // enum PK + int, no toastable column
  ASSERT_TRUE(result.contains("toast"));
  EXPECT_TRUE(result["toast"].is_null());
}

TEST_F(PostgresMCPServerTest, TableDetailsColumnsIncludeStorageAndCompression) {
  json result = srv->call_table("grocery", "users");
  ASSERT_TRUE(result["columns"].contains("email"));
  auto& email_col = result["columns"]["email"];
  EXPECT_EQ(email_col["storage"].get<std::string>(), "extended");
  EXPECT_EQ(email_col["compression"].get<std::string>(), "default");

  json fixed = srv->call_table("grocery", "role_settings");
  ASSERT_TRUE(fixed["columns"].contains("max_sessions"));
  EXPECT_EQ(fixed["columns"]["max_sessions"]["storage"].get<std::string>(), "plain");
}

// --- listLanguages ---

TEST_F(PostgresMCPServerTest, ListLanguagesReturnsPlpgsql) {
  json result = srv->call_languages();
  ASSERT_TRUE(result.contains("plpgsql"));
  auto& lang = result["plpgsql"];
  EXPECT_TRUE(lang["trusted"].get<bool>());
  EXPECT_TRUE(lang["procedural"].get<bool>());
}

// --- listExtendedStatistics ---

TEST_F(PostgresMCPServerTest, ListExtendedStatisticsReturnsStatsObject) {
  json result = srv->call_extended_statistics("grocery");
  ASSERT_TRUE(result.contains("orders_stats"));
  auto& stats = result["orders_stats"];
  EXPECT_EQ(stats["table"].get<std::string>(), "grocery.orders");
  EXPECT_EQ(stats["description"].get<std::string>(), "user_id/amount correlation");
  ASSERT_TRUE(stats["columns"].is_array());
  std::vector<std::string> cols(stats["columns"].begin(), stats["columns"].end());
  EXPECT_NE(std::find(cols.begin(), cols.end(), "user_id"), cols.end());
  EXPECT_NE(std::find(cols.begin(), cols.end(), "amount"), cols.end());
  ASSERT_TRUE(stats["kinds"].is_array());
  std::vector<std::string> kinds(stats["kinds"].begin(), stats["kinds"].end());
  EXPECT_NE(std::find(kinds.begin(), kinds.end(), "dependencies"), kinds.end());
}

// A CREATE STATISTICS that has never been ANALYZEd has a catalog row, no data,
// and no effect on any plan. Through 4.2.0 listExtendedStatistics reported it
// identically to a working one -- and two prompts check whether extended
// statistics "exist" before recommending any, so that difference decides
// whether the advice is right. Built on its own schema rather than the
// fixture's so the ANALYZE here cannot perturb another test's timestamps.
TEST_F(PostgresMCPServerTest, ExtendedStatisticsSayWhetherTheyHaveBeenBuilt) {
  const std::string sch = "xs_" + std::to_string(getpid());
  pqxx::connection owner(test_url);
  {
    pqxx::nontransaction n(owner);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".t (a int, b int)");
    n.exec("INSERT INTO " + sch + ".t SELECT i, i % 7 FROM generate_series(1, 500) AS i");
    n.exec("CREATE STATISTICS " + sch + ".t_stats (dependencies, ndistinct) ON a, b FROM " + sch + ".t");
  }

  json before = srv->call_extended_statistics(sch);
  ASSERT_TRUE(before.contains("t_stats")) << before.dump(2);
  // Defined, and inert. The kinds it was declared with are present; the kinds
  // actually computed are not, because none have been.
  EXPECT_FALSE(before["t_stats"]["built"].get<bool>()) << before.dump(2);
  EXPECT_TRUE(before["t_stats"]["built_kinds"].empty());
  EXPECT_FALSE(before["t_stats"]["kinds"].empty());

  { pqxx::nontransaction n(owner); n.exec("ANALYZE " + sch + ".t"); }

  json after = srv->call_extended_statistics(sch);
  ASSERT_TRUE(after.contains("t_stats"));
  EXPECT_TRUE(after["t_stats"]["built"].get<bool>()) << after.dump(2);
  std::vector<std::string> bk(after["t_stats"]["built_kinds"].begin(),
                              after["t_stats"]["built_kinds"].end());
  EXPECT_NE(std::find(bk.begin(), bk.end(), "dependencies"), bk.end());
  EXPECT_NE(std::find(bk.begin(), bk.end(), "ndistinct"), bk.end());

  // stxdinherit became part of the key in PostgreSQL 15; below that the
  // question does not exist and the key is null rather than an invented value.
  if (owner.server_version() >= 150000)
    EXPECT_TRUE(after["t_stats"]["built_for_inherited"].is_array()) << after.dump(2);
  else
    EXPECT_TRUE(after["t_stats"]["built_for_inherited"].is_null());

  { pqxx::nontransaction n(owner); n.exec("DROP SCHEMA " + sch + " CASCADE"); }
}

// idx_scan = 0 is not "nothing uses this index" -- it is "nothing has used it
// since the counters were reset", and pg_stat_reset() zeroes it along with
// everything else. On a database whose stats were reset four days ago that
// difference decides whether dropping a 1.9 GB index is safe, and it has
// already produced a wrong recommendation on a real one.
TEST_F(PostgresMCPServerTest, ScanCountersCarryTheWindowTheyCover) {
  pqxx::connection c(test_url);
  pqxx::nontransaction n(c);
  const std::string expected = n.query_value<std::string>(
      "SELECT COALESCE(stats_reset::text, '') FROM pg_stat_database "
      "WHERE datname = current_database()");

  // Both tools that drive an irreversible decision from a scan counter.
  json dup = srv->call_duplicate_indexes("grocery", "");
  ASSERT_TRUE(dup.contains("counters_since")) << dup.dump(2);

  json ts = srv->call_table_stats("grocery", "users");
  ASSERT_TRUE(ts.contains("counters_since")) << ts.dump(2);

  // Wired to pg_stat_database rather than to something that merely looks like
  // a timestamp: the two must be the same reading. Where the database carries
  // no reset time -- any database nobody has reset, and since PostgreSQL 15
  // any database after crash recovery -- the earliest reset among the
  // server-wide views stands in, and the source says so.
  std::string want = expected, source = "pg_stat_database";
  if (expected.empty()) {
    const pqxx::result earliest = n.exec(
        "SELECT source, stats_reset::text FROM ("
        "  SELECT 'pg_stat_archiver' AS source, stats_reset FROM pg_stat_archiver"
        "  UNION ALL SELECT 'pg_stat_bgwriter', stats_reset FROM pg_stat_bgwriter"
        "  UNION ALL SELECT 'pg_stat_wal', stats_reset FROM pg_stat_wal) AS x "
        "WHERE stats_reset IS NOT NULL ORDER BY stats_reset, source LIMIT 1");
    ASSERT_EQ(earliest.size(), 1u);
    source = earliest[0][0].as<std::string>();
    want = earliest[0][1].as<std::string>();
  }
  for (const json* r : {&dup, &ts}) {
    ASSERT_TRUE((*r)["counters_since"].is_string()) << (*r)["counters_since"].dump();
    // Same instant, whatever the two renderings look like textually.
    const std::string got = (*r)["counters_since"].get<std::string>();
    EXPECT_TRUE(n.query_value<bool>(
        "SELECT " + n.quote(got) + "::timestamptz = " + n.quote(want) + "::timestamptz"))
        << "tool: " << got << "  catalog: " << want;
    EXPECT_EQ((*r)["counters_since_source"], source) << r->dump(2);
  }
  // The earliest, so a reset of one server-wide view cannot date the table
  // counters by itself: never later than any of the three.
  EXPECT_TRUE(n.query_value<bool>(
      "SELECT " + n.quote(dup["counters_since"].get<std::string>()) + "::timestamptz <= ALL ("
      "  SELECT stats_reset FROM pg_stat_archiver UNION ALL"
      "  SELECT stats_reset FROM pg_stat_bgwriter UNION ALL"
      "  SELECT stats_reset FROM pg_stat_wal)") || !expected.empty());
}

// PostgreSQL 19 dates each table's and each index's counters on their own
// (stats_reset on pg_stat_*_tables and _indexes), and a single-table reset is
// exactly what the instance-wide counters_since cannot see. On 19 the table's
// own value is counters_since wherever it is set; before 19 nothing changes.
TEST_F(PostgresMCPServerTest, A19TableCarriesItsOwnStatsReset) {
  const std::string sch = "osr_" + std::to_string(getpid());
  pqxx::connection c(test_url);
  struct Drop {
    pqxx::connection& c; std::string sch;
    ~Drop() {
      try { pqxx::nontransaction n(c); n.exec("DROP SCHEMA IF EXISTS " + sch + " CASCADE"); }
      catch (...) {}
    }
  } drop{c, sch};
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".t (a int, b int)");
    n.exec("CREATE INDEX t_a1 ON " + sch + ".t (a)");
    n.exec("CREATE INDEX t_a2 ON " + sch + ".t (a)");
    // Covers both of the above, so they are also reported as redundant.
    n.exec("CREATE INDEX t_ab ON " + sch + ".t (a, b)");
    n.exec("CREATE TABLE " + sch + ".p (a int) PARTITION BY LIST (a)");
    n.exec("CREATE TABLE " + sch + ".p_one PARTITION OF " + sch + ".p FOR VALUES IN (1)");
    n.exec("INSERT INTO " + sch + ".t VALUES (1)");
    n.exec("INSERT INTO " + sch + ".p VALUES (1)");
  }
  const bool v19 = pg_server_version_num(test_url) >= 190000;

  json before = srv->call_table_stats(sch, "t");
  ASSERT_TRUE(before.contains("counters_since")) << before.dump(2);
  EXPECT_NE(before["counters_since_source"], "pg_stat_user_tables") << before.dump(2);
  if (v19) {
    ASSERT_TRUE(before.contains("stats_reset")) << before.dump(2);
    EXPECT_TRUE(before["stats_reset"].is_null()) << "never reset: " << before.dump(2);
  } else {
    EXPECT_FALSE(before.contains("stats_reset")) << before.dump(2);
  }

  {
    pqxx::nontransaction n(c);
    n.exec("SELECT pg_stat_reset_single_table_counters('" + sch + ".t'::regclass)");
  }
  json after = srv->call_table_stats(sch, "t");
  if (v19) {
    ASSERT_TRUE(after["stats_reset"].is_string()) << after.dump(2);
    EXPECT_EQ(after["counters_since"], after["stats_reset"]) << after.dump(2);
    EXPECT_EQ(after["counters_since_source"], "pg_stat_user_tables") << after.dump(2);
    // The reset named the table, and an index is a relation of its own: its
    // date is its own, not the table's.
    EXPECT_NE(after["indexes"]["t_a1"]["stats_reset"], after["stats_reset"]) << after.dump(2);
    // listTableStats is built from the same fragment and must agree.
    json lts = srv->call_list_table_stats(sch);
    EXPECT_EQ(lts["t"]["stats_reset"], after["stats_reset"]) << lts.dump(2);
  } else {
    EXPECT_FALSE(after.contains("stats_reset")) << after.dump(2);
    EXPECT_NE(after["counters_since_source"], "pg_stat_user_tables") << after.dump(2);
  }

  // An index reset after its table dates the answer from then: index_uses
  // are in it too, and the table's date would claim a longer window for
  // them than they have had. A reset of a relation with no statistics yet
  // leaves its stats_reset null, so the index is scanned first.
  if (v19) {
    {
      pqxx::nontransaction n(c);
      n.exec("SET enable_seqscan = off");
      n.exec("SELECT count(*) FROM " + sch + ".t WHERE a = 1");
      n.exec("SELECT pg_stat_force_next_flush()");
    }
    std::string used;
    const json scanned = srv->call_table_stats(sch, "t");
    for (const auto& [name, ix] : scanned["indexes"].items())
      if (ix["index_uses"].is_number() && ix["index_uses"].get<long long>() > 0) used = name;
    ASSERT_FALSE(used.empty()) << "no index was scanned";
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    {
      pqxx::nontransaction n(c);
      n.exec("SELECT pg_stat_reset_single_table_counters('" + sch + "." + used + "'::regclass)");
    }
    json later = srv->call_table_stats(sch, "t");
    ASSERT_TRUE(later["indexes"][used]["stats_reset"].is_string()) << later.dump(2);
    EXPECT_EQ(later["counters_since"], later["indexes"][used]["stats_reset"]) << later.dump(2);
    EXPECT_EQ(later["counters_since_source"], "pg_stat_user_indexes") << later.dump(2);
    EXPECT_NE(later["counters_since"], later["stats_reset"]) << later.dump(2);
  }

  // Each index of an identical pair, and each partition, carries its own.
  json dup = srv->call_duplicate_indexes(sch, "t");
  ASSERT_EQ(dup["identical"].size(), 1u) << dup.dump(2);
  for (const auto& ix : dup["identical"][0]["indexes"])
    EXPECT_EQ(ix.contains("stats_reset"), v19) << ix.dump(2);
  ASSERT_FALSE(dup["redundant"].empty()) << dup.dump(2);
  for (const auto& red : dup["redundant"]) {
    EXPECT_EQ(red.contains("stats_reset"), v19) << red.dump(2);
    EXPECT_EQ(red.contains("covered_by_stats_reset"), v19) << red.dump(2);
  }
  json pd = srv->call_partition_details(sch, "p");
  ASSERT_EQ(pd["partitions"].size(), 1u) << pd.dump(2);
  EXPECT_EQ(pd["partitions"][0].contains("stats_reset"), v19) << pd.dump(2);
  EXPECT_EQ(after["indexes"]["t_a1"].contains("stats_reset"), v19) << after.dump(2);
}

// listSchemas dumped every relation name in every schema. On a database where
// one schema holds 1,816 tables that is an 89 kB payload past the client's
// limit, and the tool returns nothing at all.
TEST_F(PostgresMCPServerTest, ListSchemasCountsTablesRatherThanNamingThemAll) {
  json r = srv->call_schemas();
  ASSERT_TRUE(r.contains("grocery")) << r.dump(2);
  auto& g = r["grocery"];
  ASSERT_TRUE(g.contains("table_count")) << g.dump(2);
  EXPECT_GT(g["table_count"].get<int>(), 0);
  EXPECT_LE(g["tables"].size(), 25u) << "names must be capped";
  EXPECT_EQ(g["tables_truncated"].get<bool>(), g["table_count"].get<int>() > 25);
  // The count and the names agree when nothing was dropped.
  if (!g["tables_truncated"].get<bool>()) {
    EXPECT_EQ(g["tables"].size(), static_cast<size_t>(g["table_count"].get<int>()));
  }
}

// 723 roles, 689 of them identical tenants, is 165 kB and returns nothing.
// The cap must drop the crowd rather than the superusers.
TEST_F(PostgresMCPServerTest, ListRolesFiltersByPatternAndKeepsTheInterestingOnes) {
  json all = srv->call_roles();
  ASSERT_FALSE(all.empty()) << all.dump(2);
  EXPECT_LE(all.size(), 200u) << "the unfiltered list is capped";
  // The fixture's group role has a membership, so it survives any ordering
  // that puts attribute- and membership-carrying roles first.
  EXPECT_TRUE(all.contains("carrot") || all.contains("tomato")) << all.dump(2);

  json one = srv->call_roles("carro");
  ASSERT_TRUE(one.contains("carrot")) << one.dump(2);
  EXPECT_FALSE(one.contains("tomato")) << "pattern must actually filter";
}

// A full pg_settings dump is hundreds of rows; the default is now the set that
// describes THIS server rather than PostgreSQL.
TEST_F(PostgresMCPServerTest, ServerSettingsDefaultsToWhatDiffersFromTheBuiltInDefault) {
  json def = srv->call_server_settings();
  json all = srv->call_server_settings("", true);

  size_t n_def = 0, n_all = 0;
  for (auto& [cat, settings] : def.items())  { (void)cat; n_def += settings.size(); }
  for (auto& [cat, settings] : all.items())  { (void)cat; n_all += settings.size(); }
  EXPECT_GT(n_all, n_def) << "all:true must be a superset";
  EXPECT_GT(n_def, 0u) << "the harness sets several settings explicitly";

  // A pattern narrows to one setting rather than a category's worth.
  json one = srv->call_server_settings("statement_timeout", true);
  size_t n_one = 0;
  for (auto& [cat, settings] : one.items()) { (void)cat; n_one += settings.size(); }
  EXPECT_GE(n_one, 1u) << one.dump(2);
  EXPECT_LT(n_one, n_all);
}

// {} from a schema-scoped tool meant either "empty" or "does not exist", and
// bloat-and-vacuum-review defaults to public -- which several databases do not
// have. A caller following that default got silence and would conclude the
// schema was clean.
TEST_F(PostgresMCPServerTest, AMissingSchemaIsNamedRatherThanReturnedAsEmpty) {
  const std::string absent = "no_such_schema_" + std::to_string(getpid());
  for (json r : {srv->call_list_table_stats(absent),
                 srv->call_tables(absent),
                 srv->call_list_table_sizes(absent)}) {
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find(absent), std::string::npos);
    EXPECT_TRUE(r.contains("hint"));
  }
  // A schema that exists and is empty is still an empty answer, not an error.
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP SCHEMA IF EXISTS empty_sch CASCADE");
    n.exec("CREATE SCHEMA empty_sch");
  }
  json e = srv->call_list_table_stats("empty_sch");
  EXPECT_FALSE(e.contains("error")) << e.dump(2);
  EXPECT_TRUE(e.empty()) << e.dump(2);
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP SCHEMA empty_sch");
  }
}

// A publication FOR ALL TABLES resolves through pg_publication_tables to every
// table in the database, so the member list is unbounded by construction --
// the same defect listSchemas had, and worse, because one line of DDL produces
// it. Past the payload limit the tool returns nothing, so a cluster with one
// big publication reports no publications at all.
TEST_F(PostgresMCPServerTest, PublicationsCountMembersRatherThanNamingThemAll) {
  json r = srv->call_publications();
  ASSERT_FALSE(r.empty()) << r.dump(2);
  for (auto& [name, p] : r.items()) {
    ASSERT_TRUE(p.contains("table_count")) << name << ": " << p.dump(2);
    EXPECT_LE(p["tables"].size(), 50u) << name << " must cap its member names";
    EXPECT_EQ(p["tables_truncated"].get<bool>(), p["table_count"].get<int>() > 50);
    if (!p["tables_truncated"].get<bool>()) {
      EXPECT_EQ(p["tables"].size(), static_cast<size_t>(p["table_count"].get<int>())) << name;
    }
  }
}

// A statement recovered from pg_stat_statements can be unplannable because of
// the normalization rather than the statement: replacing a literal with $n
// strips its type, and a placeholder nothing constrains is assigned text at
// parse time -- before any value is bound, so params cannot fix it. Retrying
// with params and getting the identical error, with no indication the params
// were applied, is what this message exists to prevent.
TEST_F(PostgresMCPServerTest, AnUninferableParameterTypeExplainsItselfAndSaysParamsCannotHelp) {
  // CASE ... THEN $1 ELSE $2 constrains neither branch, so both become text and
  // the numeric addition has no operator.
  const std::string sql =
      "SELECT id + (CASE WHEN id > 0 THEN $1 ELSE $2 END) FROM grocery.users";
  json r = srv->call_explain_query("", sql, json::array({1, 2}), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  ASSERT_TRUE(r.contains("hint")) << r.dump(2);
  EXPECT_TRUE(r.contains("params_supplied")) << r.dump(2);
  EXPECT_TRUE(r["params_supplied"].get<bool>());
  // The two things a caller cannot otherwise learn: params were applied, and
  // no params argument will help.
  const std::string hint = r["hint"].get<std::string>();
  EXPECT_NE(hint.find("WERE applied"), std::string::npos) << hint;
  EXPECT_NE(hint.find("normalization"), std::string::npos) << hint;
}

// relkind 'p' was used in five places and only ever to print the words
// "partitioned table". tableSize's own description says "measure the
// partitions" -- an instruction this server gave no way to follow until 4.3.0.
TEST_F(PostgresMCPServerTest, ListPartitionsSummarisesAParentAndFlagsItsDefault) {
  json r = srv->call_list_partitions("grocery");
  ASSERT_TRUE(r.contains("events")) << r.dump(2);
  auto& e = r["events"];
  EXPECT_EQ(e["strategy"].get<std::string>(), "range");
  EXPECT_NE(e["key"].get<std::string>().find("at"), std::string::npos) << e["key"];
  EXPECT_EQ(e["partitions"].get<int>(), 3);
  // The finding this exists for: rows that matched no bound landed in the
  // default, which is a missing partition that has not failed loudly yet.
  EXPECT_TRUE(e["has_default"].get<bool>()) << e.dump(2);
  EXPECT_EQ(e["default_partition"].get<std::string>(), "events_default");
  EXPECT_GT(e["default_rows"].get<long long>(), 0) << e.dump(2);
  EXPECT_GE(e["rows"].get<long long>(), 4);
  EXPECT_EQ(e["sub_partitioned"].get<int>(), 0);

  // A partition is not a top-level parent and must not be listed twice.
  EXPECT_FALSE(r.contains("events_2026_01")) << r.dump(2);
}

// reltuples is -1 until the first VACUUM or ANALYZE, and it stays -1 after
// rows arrive. default_rows returned it raw, so a fresh default partition
// reported -1 rows; the obvious clamp to 0 would have been worse, calling a
// default that is filling up empty -- the one reading the field exists for.
TEST_F(PostgresMCPServerTest, NeverAnalyzedPartitionsReportNullRowsNotZero) {
  const std::string sch = "pna_" + std::to_string(getpid());
  pqxx::connection c(test_url);
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".p (a int) PARTITION BY LIST (a)");
    n.exec("CREATE TABLE " + sch + ".p_one PARTITION OF " + sch + ".p FOR VALUES IN (1)");
    // autovacuum off so nothing analyzes behind the test's back.
    n.exec("CREATE TABLE " + sch + ".p_def PARTITION OF " + sch + ".p DEFAULT"
           " WITH (autovacuum_enabled = off)");
    n.exec("INSERT INTO " + sch + ".p SELECT 7 FROM generate_series(1, 5)");
  }

  json lp = srv->call_list_partitions(sch);
  ASSERT_TRUE(lp.contains("p")) << lp.dump(2);
  EXPECT_TRUE(lp["p"]["has_default"].get<bool>());
  // Five rows are in there. -1 was wrong, and 0 would have been wrong too.
  EXPECT_TRUE(lp["p"]["default_rows"].is_null()) << lp["p"].dump(2);
  // The same for the parent's sums: no leaf is measured, so there is no sum
  // to report, and never_analyzed says why rather than a 0 that reads empty.
  EXPECT_EQ(lp["p"]["leaf_partitions"].get<int>(), 2) << lp["p"].dump(2);
  EXPECT_EQ(lp["p"]["never_analyzed"].get<int>(), 2) << lp["p"].dump(2);
  EXPECT_TRUE(lp["p"]["rows"].is_null()) << lp["p"].dump(2);
  EXPECT_TRUE(lp["p"]["size_estimate"].is_null()) << lp["p"].dump(2);

  json pd = srv->call_partition_details(sch, "p");
  ASSERT_TRUE(pd.contains("partitions")) << pd.dump(2);
  for (const auto& part : pd["partitions"]) {
    EXPECT_TRUE(part["rows"].is_null()) << part.dump(2);
    EXPECT_TRUE(part["size_estimate"].is_null()) << part.dump(2);
  }

  {
    pqxx::nontransaction n(c);
    n.exec("ANALYZE " + sch + ".p_def");
  }
  json after = srv->call_list_partitions(sch);
  ASSERT_TRUE(after["p"]["default_rows"].is_number()) << after["p"].dump(2);
  EXPECT_EQ(after["p"]["default_rows"].get<long long>(), 5);
  // One leaf measured, one not: a partial sum, and a count saying it is one.
  EXPECT_EQ(after["p"]["rows"].get<long long>(), 5) << after["p"].dump(2);
  EXPECT_EQ(after["p"]["never_analyzed"].get<int>(), 1) << after["p"].dump(2);

  pqxx::nontransaction n(c);
  n.exec("DROP SCHEMA " + sch + " CASCADE");
}

// A sub-partitioned child has no storage of its own: its rows are in its
// children. listPartitions summed direct children only, so every row held a
// level down was missing from the parent's count -- 100 of 300 here.
TEST_F(PostgresMCPServerTest, PartitionRowCountsReachEveryLeaf) {
  const std::string sch = "psub_" + std::to_string(getpid());
  pqxx::connection c(test_url);
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".ev (at date, region int) PARTITION BY RANGE (at)");
    n.exec("CREATE TABLE " + sch + ".ev_jan PARTITION OF " + sch + ".ev "
           "FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')");
    n.exec("CREATE TABLE " + sch + ".ev_feb PARTITION OF " + sch + ".ev "
           "FOR VALUES FROM ('2026-02-01') TO ('2026-03-01') PARTITION BY LIST (region)");
    n.exec("CREATE TABLE " + sch + ".ev_feb_1 PARTITION OF " + sch + ".ev_feb FOR VALUES IN (1)");
    n.exec("CREATE TABLE " + sch + ".ev_feb_2 PARTITION OF " + sch + ".ev_feb "
           "FOR VALUES IN (2) WITH (autovacuum_enabled = off)");
    n.exec("INSERT INTO " + sch + ".ev SELECT '2026-01-15', 1 FROM generate_series(1, 100)");
    n.exec("INSERT INTO " + sch + ".ev SELECT '2026-02-15', 1 FROM generate_series(1, 200)");
    n.exec("INSERT INTO " + sch + ".ev SELECT '2026-02-15', 2 FROM generate_series(1, 50)");
    n.exec("ANALYZE " + sch + ".ev_jan");
    n.exec("ANALYZE " + sch + ".ev_feb_1");
  }

  json r = srv->call_list_partitions(sch);
  ASSERT_TRUE(r.contains("ev")) << r.dump(2);
  const auto& e = r["ev"];
  EXPECT_EQ(e["partitions"].get<int>(), 2) << e.dump(2);       // direct children
  EXPECT_EQ(e["sub_partitioned"].get<int>(), 1) << e.dump(2);
  EXPECT_EQ(e["leaf_partitions"].get<int>(), 3) << e.dump(2);  // jan, feb_1, feb_2
  // jan and feb_1 are measured; feb_2 holds 50 rows and has never been.
  EXPECT_EQ(e["rows"].get<long long>(), 300) << e.dump(2);
  EXPECT_EQ(e["never_analyzed"].get<int>(), 1) << e.dump(2);
  EXPECT_GT(e["size_estimate"].get<long long>(), 0) << e.dump(2);

  pqxx::nontransaction n(c);
  n.exec("DROP SCHEMA " + sch + " CASCADE");
}

TEST_F(PostgresMCPServerTest, PartitionDetailsCarriesBoundsAndPerPartitionVacuumState) {
  json r = srv->call_partition_details("grocery", "events");
  ASSERT_TRUE(r.contains("partitions")) << r.dump(2);
  EXPECT_EQ(r["strategy"].get<std::string>(), "range");
  ASSERT_TRUE(r.contains("counters_since"));
  ASSERT_EQ(r["partitions"].size(), 3u) << r.dump(2);

  bool saw_default = false, saw_january = false;
  for (const auto& p : r["partitions"]) {
    if (p["is_default"].get<bool>()) {
      saw_default = true;
      EXPECT_EQ(p["bound"].get<std::string>(), "DEFAULT");
    } else if (p["name"].get<std::string>() == "events_2026_01") {
      saw_january = true;
      // Verbatim, not parsed: the bound carries whatever types the key
      // columns have.
      EXPECT_NE(p["bound"].get<std::string>().find("2026-01-01"), std::string::npos)
          << p["bound"];
      EXPECT_NE(p["bound"].get<std::string>().find("2026-02-01"), std::string::npos);
    }
    // The whole reason this tool exists: autovacuum runs per partition, so the
    // vacuum state lives on the child and a parent has none of its own.
    EXPECT_TRUE(p.contains("n_dead_tup")) << p.dump(2);
    EXPECT_TRUE(p.contains("last_autovacuum"));
    EXPECT_TRUE(p.contains("idx_scan"));
    EXPECT_FALSE(p["is_partitioned"].get<bool>());
  }
  EXPECT_TRUE(saw_default) << r.dump(2);
  EXPECT_TRUE(saw_january) << r.dump(2);
}

// A day-partitioned table outgrew what a client accepts, so the list is capped
// -- and the DEFAULT partition, which sorts last by name, is the one a cap
// must never cut: a growing default is the finding this tool exists for.
TEST_F(PostgresMCPServerTest, PartitionDetailsCapsTheListButKeepsTheDefault) {
  json all = srv->call_partition_details("grocery", "events");
  ASSERT_TRUE(all.contains("partitions")) << all.dump(2);
  EXPECT_EQ(all["partition_count"].get<int>(), 3);
  EXPECT_FALSE(all["partitions_truncated"].get<bool>());
  EXPECT_EQ(all["order_by"], "name");
  // By name the DEFAULT partition stays last, as it always has.
  EXPECT_TRUE(all["partitions"].back()["is_default"].get<bool>()) << all.dump(2);

  json one = srv->call_partition_details("grocery", "events", 1, "");
  ASSERT_EQ(one["partitions"].size(), 1u) << one.dump(2);
  EXPECT_TRUE(one["partitions"][0]["is_default"].get<bool>()) << one.dump(2);
  EXPECT_EQ(one["partition_count"].get<int>(), 3);
  EXPECT_TRUE(one["partitions_truncated"].get<bool>());

  json two = srv->call_partition_details("grocery", "events", 2, "oldest_vacuum");
  ASSERT_EQ(two["partitions"].size(), 2u) << two.dump(2);
  EXPECT_EQ(two["order_by"], "oldest_vacuum");
  bool kept = false;
  for (const auto& p : two["partitions"]) kept = kept || p["is_default"].get<bool>();
  EXPECT_TRUE(kept) << two.dump(2);

  EXPECT_THROW(srv->call_partition_details("grocery", "events", 5, "bound; DROP TABLE x"),
               std::runtime_error);
}

// Reaching for it after listTables named an ordinary relation is the habit
// this error exists for; "not partitioned" and "does not exist" are different
// answers.
TEST_F(PostgresMCPServerTest, PartitionDetailsSeparatesNotPartitionedFromNotThere) {
  json plain = srv->call_partition_details("grocery", "users");
  ASSERT_TRUE(plain.contains("error")) << plain.dump(2);
  EXPECT_NE(plain["error"].get<std::string>().find("not a partitioned table"),
            std::string::npos);
  EXPECT_NE(plain["hint"].get<std::string>().find("relkind"), std::string::npos);

  json gone = srv->call_partition_details("grocery", "no_such_relation_here");
  ASSERT_TRUE(gone.contains("error")) << gone.dump(2);
  EXPECT_NE(gone["error"].get<std::string>().find("no such table"), std::string::npos);
}

// checkRoleAccess answers whether a role may USE an object. Nothing answered
// the inverse, which is the whole of "role cannot be dropped because some
// objects depend on it" -- a message that reports a count and names nothing.
TEST_F(PostgresMCPServerTest, RoleDependenciesNamesWhatBlocksADropAndCountsWhatItCannotName) {
  const std::string role = "licht_dep_" + std::to_string(getpid());
  const std::string sch  = "dep_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\"");
  }
  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("CREATE SCHEMA " + sch + " AUTHORIZATION \"" + role + "\"");
    n.exec("CREATE TABLE " + sch + ".owned (a int)");
    n.exec("ALTER TABLE " + sch + ".owned OWNER TO \"" + role + "\"");
    n.exec("CREATE TABLE " + sch + ".granted (a int)");
    n.exec("GRANT SELECT ON " + sch + ".granted TO \"" + role + "\"");
    // Two classes the explicit branches do not cover, and which came back
    // with a null name until pg_identify_object became the fallback. Both go
    // with the schema, so the DROP SCHEMA CASCADE below cleans them up.
    n.exec("CREATE POLICY licht_pol ON " + sch + ".granted TO \"" + role + "\" USING (true)");
    n.exec("ALTER DEFAULT PRIVILEGES IN SCHEMA " + sch +
           " GRANT SELECT ON TABLES TO \"" + role + "\"");
  }

  json r = srv->call_role_dependencies(role);
  ASSERT_TRUE(r.contains("total")) << r.dump(2);
  EXPECT_TRUE(r["exists"].get<bool>());
  EXPECT_GE(r["total"].get<int>(), 3);
  // owner blocks DROP ROLE outright and is cleared by REASSIGN OWNED; acl is
  // cleared by DROP OWNED. Which is which decides the fix.
  ASSERT_TRUE(r["by_kind"].contains("owner")) << r.dump(2);
  EXPECT_GE(r["by_kind"]["owner"].get<int>(), 2);
  EXPECT_TRUE(r["by_kind"].contains("acl")) << r.dump(2);

  bool named_owned = false, named_granted = false;
  for (const auto& o : r["objects"]) {
    if (!o["name"].is_string()) continue;
    const std::string nm = o["name"].get<std::string>();
    if (nm == sch + ".owned")   { named_owned = true;   EXPECT_EQ(o["dependency"], "owner"); }
    if (nm == sch + ".granted") { named_granted = true; EXPECT_EQ(o["dependency"], "acl"); }
  }
  EXPECT_TRUE(named_owned) << r["objects"].dump(2);
  EXPECT_TRUE(named_granted) << r["objects"].dump(2);

  // Every row this database can resolve carries a name. The policy is the one
  // that matters: by_kind counts it as 'policy', which DROP OWNED clears, and
  // a count with nothing to point at is the DROP ROLE error message again.
  bool named_policy = false, named_default = false;
  for (const auto& o : r["objects"]) {
    ASSERT_TRUE(o["name"].is_string()) << "unnamed row: " << o.dump(2);
    const std::string nm = o["name"].get<std::string>();
    if (o["kind"] == "pg_policy") {
      named_policy = true;
      EXPECT_EQ(o["dependency"], "policy");
      EXPECT_NE(nm.find("licht_pol"), std::string::npos) << nm;
      EXPECT_NE(nm.find(sch + ".granted"), std::string::npos) << nm;
    }
    if (o["kind"] == "pg_default_acl") {
      named_default = true;
      EXPECT_NE(nm.find(sch), std::string::npos) << nm;
    }
  }
  EXPECT_TRUE(named_policy) << r["objects"].dump(2);
  EXPECT_TRUE(named_default) << r["objects"].dump(2);
  EXPECT_GE(r["by_kind"].value("policy", 0), 1) << r["by_kind"].dump(2);

  // A role nothing depends on is an answer, not an error.
  json none = srv->call_role_dependencies("no_such_role_" + std::to_string(getpid()));
  EXPECT_FALSE(none["exists"].get<bool>()) << none.dump(2);
  EXPECT_EQ(none["total"].get<int>(), 0);

  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("DROP SCHEMA " + sch + " CASCADE");
  }
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

// pg_authid has no public SELECT. The first version of this tool joined it,
// and every non-superuser -- the role most likely to be asking before a DROP
// ROLE it cannot itself run -- got "permission denied for table pg_authid" and
// no answer. pg_roles carries everything this tool reads. The superuser test
// above cannot see the difference, which is why this one exists.
TEST_F(PostgresMCPServerTest, RoleDependenciesAnswersABareLoginRole) {
  const std::string asker  = "licht_depask_" + std::to_string(getpid());
  const std::string target = "licht_deptgt_" + std::to_string(getpid());
  const std::string sch    = "depb_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + asker + "\"");
    n.exec("CREATE ROLE \"" + asker + "\" LOGIN");
    n.exec("DROP ROLE IF EXISTS \"" + target + "\"");
    n.exec("CREATE ROLE \"" + target + "\"");
  }
  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("CREATE SCHEMA " + sch + " AUTHORIZATION \"" + target + "\"");
  }
  const std::string url = std::regex_replace(
      test_url, std::regex(R"(\buser\s*=\s*\S+)"), "") + " user=" + asker;

  // Same two reasons this may be impossible here as the other restricted-role
  // tests: peer auth refuses the login, or a forced-user pooler hands back the
  // superuser's session whichever role was asked for.
  bool usable = false;
  try {
    pqxx::connection probe(url);
    pqxx::work t(probe);
    usable = (t.exec("SELECT current_user")[0][0].as<std::string>() == asker);
  } catch (const std::exception&) {
  }

  if (usable) {
    PostgresMCPServer unpriv{url};
    json r = unpriv.call_role_dependencies(target);
    ASSERT_FALSE(r.contains("error")) << r.dump(2);
    ASSERT_TRUE(r.contains("total")) << r.dump(2);
    EXPECT_TRUE(r["exists"].get<bool>());
    EXPECT_GE(r["total"].get<int>(), 1);
    bool named = false;
    for (const auto& o : r["objects"])
      if (o["name"].is_string() && o["name"].get<std::string>() == sch) named = true;
    EXPECT_TRUE(named) << r["objects"].dump(2);
  }

  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("DROP SCHEMA " + sch);
  }
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + target + "\"");
    n.exec("DROP ROLE IF EXISTS \"" + asker + "\"");
  }
  if (!usable) GTEST_SKIP() << "cannot log in as an unprivileged role here";
}

// Both of these fail in the direction that reads as healthy: a disabled
// trigger keeps its whole definition, and an invalid index keeps its whole
// definition while occupying disk, being maintained on every write, and never
// being used by the planner. tableDetails showed neither until 4.3.1.
TEST_F(PostgresMCPServerTest, TableDetailsSaysWhenATriggerIsOffAndAnIndexIsInvalid) {
  const std::string sch = "tdstate_" + std::to_string(getpid());
  pqxx::connection c(test_url);
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".t (a int, b int)");
    n.exec("CREATE INDEX t_a_idx ON " + sch + ".t (a)");
    n.exec("CREATE INDEX t_b_idx ON " + sch + ".t (b)");
    n.exec("CREATE TRIGGER live AFTER INSERT ON " + sch + ".t "
           "FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()");
    n.exec("CREATE TRIGGER sleeping AFTER UPDATE ON " + sch + ".t "
           "FOR EACH ROW EXECUTE FUNCTION suppress_redundant_updates_trigger()");
    n.exec("ALTER TABLE " + sch + ".t DISABLE TRIGGER sleeping");
    // A genuinely failed CREATE INDEX CONCURRENTLY cannot be staged in a
    // test, so the catalog is set to what one leaves behind. Superuser-only,
    // which the fixture's connection is.
    n.exec("UPDATE pg_index SET indisvalid = false "
           "WHERE indexrelid = '" + sch + ".t_b_idx'::regclass");
  }

  json r = srv->call_table(sch, "t");
  ASSERT_TRUE(r.contains("indexes")) << r.dump(2);
  EXPECT_TRUE(r["indexes"]["t_a_idx"]["valid"].get<bool>()) << r["indexes"].dump(2);
  EXPECT_FALSE(r["indexes"]["t_b_idx"]["valid"].get<bool>()) << r["indexes"].dump(2);
  // The definition is identical either way, which is why the flag is needed.
  EXPECT_NE(r["indexes"]["t_b_idx"]["definition"].get<std::string>().find("t_b_idx"),
            std::string::npos);

  ASSERT_TRUE(r.contains("triggers")) << r.dump(2);
  EXPECT_EQ(r["triggers"]["live"]["enabled"], "enabled") << r["triggers"].dump(2);
  EXPECT_EQ(r["triggers"]["sleeping"]["enabled"], "disabled") << r["triggers"].dump(2);

  {
    pqxx::nontransaction n(c);
    n.exec("DROP SCHEMA " + sch + " CASCADE");
  }
}

// The standing cause of "the new table is not readable and every old one is":
// a missing default, which presents as a broken grant.
TEST_F(PostgresMCPServerTest, DefaultPrivilegesReportWhatTheNextObjectWillGet) {
  const std::string sch = "dacl_" + std::to_string(getpid());
  // A global entry for a throwaway role, so the superuser the other tests run
  // as keeps its hard-wired defaults.
  const std::string grantor = "licht_dacl_" + std::to_string(getpid());
  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("ALTER DEFAULT PRIVILEGES IN SCHEMA " + sch + " GRANT SELECT ON TABLES TO PUBLIC");
    n.exec("DROP ROLE IF EXISTS \"" + grantor + "\"");
    n.exec("CREATE ROLE \"" + grantor + "\"");
    n.exec("ALTER DEFAULT PRIVILEGES FOR ROLE \"" + grantor + "\" GRANT SELECT ON TABLES TO PUBLIC");
  }
  json r = srv->call_default_privileges(sch);
  ASSERT_TRUE(r.contains("default_privileges")) << r.dump(2);
  // Per-schema entries are ADDED to the global ones, so naming a schema must
  // return both: the first version filtered the global entry out and answered
  // half of "what will the next table here get".
  const json* schema_entry = nullptr;
  bool saw_global = false;
  for (const auto& d : r["default_privileges"]) {
    if (d["scope"] == "schema") {
      EXPECT_EQ(d["schema"].get<std::string>(), sch) << d.dump(2);
      schema_entry = &d;
    }
    if (d["scope"] == "global" && d["granted_by"] == grantor) saw_global = true;
  }
  EXPECT_TRUE(saw_global) << r.dump(2);
  ASSERT_NE(schema_entry, nullptr) << r.dump(2);
  auto& e = *schema_entry;
  EXPECT_EQ(e["scope"].get<std::string>(), "schema");
  EXPECT_EQ(e["schema"].get<std::string>(), sch);
  EXPECT_EQ(e["object_type"].get<std::string>(), "table");
  ASSERT_TRUE(e["grants"].contains("PUBLIC")) << e.dump(2);
  // granted_by matters: a default applies only to objects the granting role
  // creates, so the entry is inert for anybody else.
  EXPECT_TRUE(e.contains("granted_by"));

  // A schema that does not exist is an error, as everywhere else. An empty
  // list would read as "no defaults are set", which is a different answer.
  json gone = srv->call_default_privileges(sch + "_absent");
  ASSERT_TRUE(gone.contains("error")) << gone.dump(2);
  EXPECT_NE(gone["error"].get<std::string>().find("no such schema"), std::string::npos);
  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("ALTER DEFAULT PRIVILEGES IN SCHEMA " + sch + " REVOKE SELECT ON TABLES FROM PUBLIC");
    n.exec("DROP SCHEMA " + sch + " CASCADE");
    n.exec("DROP OWNED BY \"" + grantor + "\"");
    n.exec("DROP ROLE IF EXISTS \"" + grantor + "\"");
  }
}

// Large objects live in a catalog, so every size tool here is blind to them --
// "the database grew and no table did".
TEST_F(PostgresMCPServerTest, LargeObjectsAreCountedAndDeliberatelyNotSized) {
  json before = srv->call_large_objects();
  ASSERT_TRUE(before.contains("total")) << before.dump(2);
  const int n0 = before["total"].get<int>();

  pqxx::connection owner(test_url);
  long long oid = 0;
  {
    pqxx::nontransaction n(owner);
    oid = n.query_value<long long>("SELECT lo_create(0)");
  }
  json after = srv->call_large_objects();
  EXPECT_EQ(after["total"].get<int>(), n0 + 1) << after.dump(2);
  EXPECT_FALSE(after["by_owner"].empty()) << after.dump(2);
  // Sizes are absent on purpose rather than null: the bytes are in
  // pg_largeobject, which is not publicly readable.
  for (auto& [k, v] : after.items()) { (void)v; EXPECT_NE(k, "bytes"); }
  EXPECT_NE(after["note"].get<std::string>().find("pg_largeobject"), std::string::npos);
  {
    pqxx::nontransaction n(owner);
    n.exec("SELECT lo_unlink(" + std::to_string(oid) + ")");
  }
}

// The only source of replication lag as a TIME. replicationSlots reports what
// a slot retains in bytes; subscriptionStats cannot measure lag at all.
TEST_F(PostgresMCPServerTest, ReplicationStatsReportsSendersAndOrigins) {
  json r = srv->call_replication_stats();
  ASSERT_TRUE(r.contains("replication")) << r.dump(2);
  ASSERT_TRUE(r.contains("origins")) << r.dump(2);
  ASSERT_TRUE(r.contains("note"));
  // Each half is on its own savepoint, so one being refused leaves the other
  // answered rather than failing the call.
  EXPECT_TRUE(r["replication"].is_object());
  EXPECT_TRUE(r["origins"].is_object());

  // The harness runs a standby, so the primary has a sender to report.
  if (std::getenv("STANDBY_URL") != nullptr && !r["replication"].contains("error")) {
    ASSERT_FALSE(r["replication"].empty()) << r["replication"].dump(2);
    for (auto& [name, s] : r["replication"].items()) {
      // The key carries the pid. A walreceiver's default application_name is
      // its cluster_name, which Debian sets per major rather than per host, so
      // two standbys routinely share one -- and a name-only key would fold
      // them into a single entry with nothing to say so.
      EXPECT_NE(name.find("pid " + std::to_string(s["pid"].get<int>())),
                std::string::npos) << name;
      EXPECT_TRUE(s.contains("application_name")) << s.dump(2);
      EXPECT_TRUE(s.contains("state")) << s.dump(2);
      EXPECT_TRUE(s.contains("sent_lsn"));
      EXPECT_TRUE(s.contains("replay_lag_s"));
      EXPECT_TRUE(s.contains("replay_behind_bytes"));
    }
  }
}

// work_mem alone changes the ALGORITHM rather than the cost. Until 4.3.0 the
// plan was always built in this server's session, which is not the one the
// statement runs in.
TEST_F(PostgresMCPServerTest, PlannerSettingsChangeThePlanAndAreReported) {
  const std::string sql =
      "SELECT id, count(*) FROM grocery.users GROUP BY id";

  json small = srv->call_explain_query("", sql, json::array(), false, 0,
                                       json{{"work_mem", "64kB"},
                                            {"enable_hashagg", "off"}}, "");
  ASSERT_TRUE(small.contains("planning_environment")) << small.dump(2);
  EXPECT_EQ(small["planning_environment"]["applied"]["work_mem"], "64kB");
  EXPECT_EQ(small["planning_environment"]["applied"]["enable_hashagg"], "off");
  // EXPLAIN (SETTINGS) is the server's own account of what it planned under,
  // so the two must agree -- that pairing is the whole point of 4.2.1's
  // SETTINGS block plus this argument.
  ASSERT_TRUE(small["plan"][0].contains("Settings")) << small["plan"][0].dump(2);
  EXPECT_EQ(small["plan"][0]["Settings"]["enable_hashagg"], "off");

  // ...and it really is local: a later call with no settings sees none of it.
  json plain = srv->call_explain_query("", sql, json::array(), false, 0);
  EXPECT_FALSE(plain.contains("planning_environment")) << plain.dump(2);
  if (plain["plan"][0].contains("Settings")) {
    EXPECT_FALSE(plain["plan"][0]["Settings"].contains("enable_hashagg"))
        << "set_config(is_local) must not survive the transaction";
  }
}

// An allowlist, not a denylist. An arbitrary passthrough would hand away
// default_transaction_read_only, statement_timeout and role -- three of this
// server's four safety properties -- through a convenience argument.
TEST_F(PostgresMCPServerTest, OnlyPlannerSettingsAreAccepted) {
  const std::string sql = "SELECT 1";
  for (const auto& bad : {"default_transaction_read_only", "statement_timeout",
                          "role", "session_authorization", "search_path"}) {
    json r = srv->call_explain_query("", sql, json::array(), false, 0,
                                     json{{bad, "x"}}, "");
    ASSERT_TRUE(r.contains("error")) << bad << ": " << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find(bad), std::string::npos);
    // Refused, not ignored: no plan comes back at all, because a plan labelled
    // as built under an environment that was never applied is the failure this
    // whole release keeps correcting.
    EXPECT_FALSE(r.contains("plan")) << bad << ": " << r.dump(2);
  }
  // search_path is excluded on purpose and the refusal says why.
  json sp = srv->call_explain_query("", sql, json::array(), false, 0,
                                    json{{"search_path", "public"}}, "");
  EXPECT_NE(sp["hint"].get<std::string>().find("resolves"), std::string::npos)
      << sp["hint"];
}

// --- the execution budget: settings under analyze ---
//
// analyze EXECUTES, and then caller settings set the footprint of a statement
// that really runs. Neither the read-only guard nor the timeout bounds memory,
// so executing under explicit settings is bounded by the host capacity the
// operator declared, and refused outright where none is declared.
namespace {
// A server over the test database with host capacity declared through the
// environment, exactly as a single-DATABASE_URL deployment declares it. The
// fixture clears these variables, and this restores that state before
// returning, so no other test sees them.
std::unique_ptr<PostgresMCPServer> server_with_capacity(const std::string& url,
                                                        const char* ram_mb,
                                                        const char* vcpus) {
  ::setenv("PG_LICHT_HOST_RAM_MB", ram_mb, 1);
  ::setenv("PG_LICHT_HOST_VCPUS", vcpus, 1);
  auto reg = pglicht::ConnectionRegistry::from_url(url, "pg-licht-test");
  ::unsetenv("PG_LICHT_HOST_RAM_MB");
  ::unsetenv("PG_LICHT_HOST_VCPUS");
  return std::make_unique<PostgresMCPServer>(std::move(reg));
}

// A table big enough for the planner to go parallel once the costs allow it,
// and a sort to give the plan a node bounded by work_mem.
struct BudgetTable {
  std::string sch;
  pqxx::connection c;
  explicit BudgetTable(const std::string& url)
      : sch("eb_" + std::to_string(getpid())), c(url) {
    pqxx::nontransaction n(c);
    n.exec("CREATE SCHEMA " + sch);
    n.exec("CREATE TABLE " + sch + ".t AS SELECT g AS id, g % 97 AS k "
           "FROM generate_series(1, 100000) AS g");
    n.exec("ANALYZE " + sch + ".t");
  }
  ~BudgetTable() {
    try { pqxx::nontransaction n(c); n.exec("DROP SCHEMA " + sch + " CASCADE"); }
    catch (...) {}
  }
  std::string sort_sql() const { return "SELECT id FROM " + sch + ".t ORDER BY k"; }
  std::string count_sql() const { return "SELECT count(*) FROM " + sch + ".t"; }
};

json parallel_settings() {
  return json{{"max_parallel_workers_per_gather", "4"}, {"parallel_setup_cost", "0"},
              {"parallel_tuple_cost", "0"}, {"min_parallel_table_scan_size", "0"}};
}
}  // namespace

TEST_F(PostgresMCPServerTest, WithNoDeclaredCapacityNoSettingsAreExecuted) {
  // The fixture's server declares no capacity.
  BudgetTable t(test_url);
  json r = srv->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                   json{{"work_mem", "4MB"}}, "");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  // Planned under the settings, never executed under them.
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  ASSERT_TRUE(r.contains("plan"));
  EXPECT_NE(r["note"].get<std::string>().find("host_ram_mb"), std::string::npos) << r["note"];
  const auto& b = r["planning_environment"]["execution_budget"];
  EXPECT_FALSE(b["allowed"].get<bool>()) << b.dump(2);
  EXPECT_TRUE(b["host"].empty()) << b.dump(2);

  // Unchanged without settings: the connection's own environment runs.
  json plain = srv->call_explain_query("", t.sort_sql(), json::array(), true, 5000);
  EXPECT_TRUE(plain["analyzed"].get<bool>()) << plain.dump(2);

  // plan_as_role alone is production's own environment, and is not budgeted.
  const std::string role = "licht_eb_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\"");
    n.exec("ALTER ROLE \"" + role + "\" SET work_mem = '8MB'");
  }
  json as_role = srv->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                         json::object(), role);
  EXPECT_TRUE(as_role["analyzed"].get<bool>()) << as_role.dump(2);
  EXPECT_FALSE(as_role["planning_environment"].contains("execution_budget"))
      << as_role["planning_environment"].dump(2);
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

TEST_F(PostgresMCPServerTest, SettingsWithinTheDeclaredBudgetAreExecuted) {
  BudgetTable t(test_url);
  auto s = server_with_capacity(test_url, "8192", "16");
  json r = s->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                 json{{"work_mem", "4MB"}}, "");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_TRUE(r["analyzed"].get<bool>()) << r.dump(2);
  const auto& b = r["planning_environment"]["execution_budget"];
  EXPECT_TRUE(b["allowed"].get<bool>()) << b.dump(2);
  EXPECT_EQ(b["host"]["source"], "environment") << b.dump(2);
  // A tenth of 8192 MB.
  EXPECT_EQ(b["memory_budget_bytes"].get<long long>(), 8192LL * 1048576 / 10);
  EXPECT_GE(b["memory_nodes"].get<int>(), 1) << b.dump(2);
  EXPECT_GE(b["worst_case_memory_bytes"].get<long long>(), 4LL * 1048576) << b.dump(2);
  EXPECT_LE(b["worst_case_memory_bytes"].get<long long>(),
            b["memory_budget_bytes"].get<long long>());
}

TEST_F(PostgresMCPServerTest, MemoryBeyondTheDeclaredBudgetIsPlannedButNotExecuted) {
  BudgetTable t(test_url);
  // A tenth of 1024 MB is about 102 MB; one sort at 1GB is past it.
  auto s = server_with_capacity(test_url, "1024", "16");
  json r = s->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                 json{{"work_mem", "1GB"}}, "");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  ASSERT_TRUE(r.contains("plan"));
  EXPECT_NE(r["note"].get<std::string>().find("worst-case memory"), std::string::npos)
      << r["note"];
  const auto& b = r["planning_environment"]["execution_budget"];
  EXPECT_FALSE(b["allowed"].get<bool>());
  EXPECT_GE(b["worst_case_memory_bytes"].get<long long>(), 1024LL * 1048576) << b.dump(2);
}

TEST_F(PostgresMCPServerTest, WorkersBeyondTheDeclaredBudgetArePlannedButNotExecuted) {
  BudgetTable t(test_url);
  // Four vCPUs allow one worker; the settings make the planner ask for four.
  auto small = server_with_capacity(test_url, "65536", "4");
  json r = small->call_explain_query("", t.count_sql(), json::array(), true, 5000,
                                     parallel_settings(), "");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  const auto& b = r["planning_environment"]["execution_budget"];
  ASSERT_GT(b["workers_planned"].get<int>(), 1)
      << "the planner did not go parallel, so this test proves nothing: " << r["plan"].dump(2);
  EXPECT_EQ(b["workers_budget"].get<int>(), 1);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_NE(r["note"].get<std::string>().find("parallel worker"), std::string::npos)
      << r["note"];

  // Sixteen vCPUs allow four, and the same call runs.
  auto big = server_with_capacity(test_url, "65536", "16");
  json ok = big->call_explain_query("", t.count_sql(), json::array(), true, 5000,
                                    parallel_settings(), "");
  EXPECT_TRUE(ok["analyzed"].get<bool>()) << ok.dump(2);
}

// --- budgets.ini: the ratios behind the execution budget ---
namespace {
// A file in a fresh directory with the given mode, removed with the directory.
struct BudgetsFile {
  std::string dir, path;
  BudgetsFile(const std::string& body, mode_t mode = 0644) {
    dir = fresh_temp_path("licht-budgets");
    std::filesystem::create_directories(dir);
    path = dir + "/budgets.ini";
    std::ofstream(path) << body;
    set_mode(path, mode);
  }
  ~BudgetsFile() { std::filesystem::remove_all(dir); }
};
}  // namespace

TEST(BudgetsTest, WithNoFileTheBuiltInRatiosApply) {
  const auto b = pglicht::Budgets::load("");
  EXPECT_EQ(b.analyze_memory_percent, 10);
  EXPECT_EQ(b.analyze_vcpus_per_worker, 4);
  EXPECT_EQ(b.payload_max_kb, 0);   // off until measured against a client
  EXPECT_EQ(b.source, "built-in defaults");
}

TEST(BudgetsTest, TheShippedExampleLoadsAndStatesTheDefaults) {
  // The example documents the defaults; if either drifts, this says so. Its
  // CONTENT is what is under test, so it is copied to a 0644 file first: a
  // checkout's mode follows the umask, and a group-writable one is refused by
  // design -- which AFileOthersCanWriteIsRefused covers.
  std::ifstream in(PGLICHT_EXAMPLE_BUDGETS);
  ASSERT_TRUE(in) << PGLICHT_EXAMPLE_BUDGETS;
  std::stringstream body;
  body << in.rdbuf();
  BudgetsFile copy(body.str(), 0644);
  const auto ex = pglicht::Budgets::load(copy.path);
  const pglicht::Budgets def;
  EXPECT_EQ(ex.analyze_memory_percent, def.analyze_memory_percent);
  EXPECT_EQ(ex.analyze_vcpus_per_worker, def.analyze_vcpus_per_worker);
  EXPECT_EQ(ex.payload_max_kb, def.payload_max_kb);
}

TEST(BudgetsTest, ReadsBothRatiosAndNamesTheFile) {
  BudgetsFile f("; limits\n[analyze]\nmemory_percent = 25   ; a quarter\n"
                "vcpus_per_worker = 2\n");
  const auto b = pglicht::Budgets::load(f.path);
  EXPECT_EQ(b.analyze_memory_percent, 25);
  EXPECT_EQ(b.analyze_vcpus_per_worker, 2);
  EXPECT_EQ(b.source, f.path);
}

TEST(BudgetsTest, AnythingItDoesNotUnderstandFailsAtStartup) {
  // A typo that silently kept the default would leave the operator believing
  // a limit is in force that is not.
  for (const char* body : {
         "[analyze]\nmemory_percent = 0\n",          // zero is no budget at all
         "[analyze]\nmemory_percent = 101\n",        // more than the machine
         "[analyze]\nmemory_percent = ten\n",
         "[analyze]\nvcpus_per_worker = 0\n",        // would divide by zero
         "[analyze]\nmemory_precent = 10\n",         // misspelt key
         "[analyse]\nmemory_percent = 10\n",         // misspelt section
         "memory_percent = 10\n",                    // outside any section
         "[payload]\nmax_kb = -1\n",
         "[payload]\nmax_kb = 1048577\n",           // past the documented ceiling
         "[payload]\nmax_bytes = 96\n",             // wrong key for the section
         "[payload]\nmemory_percent = 10\n",        // right key, wrong section
       }) {
    BudgetsFile f(body);
    EXPECT_THROW(pglicht::Budgets::load(f.path), std::runtime_error) << body;
  }
  EXPECT_THROW(pglicht::Budgets::load("/nonexistent/budgets.ini"), std::runtime_error);
}

TEST(BudgetsTest, PayloadLimitIsReadAndZeroTurnsItOff) {
  BudgetsFile f("[analyze]\nmemory_percent = 10\n\n[payload]\nmax_kb = 256\n");
  EXPECT_EQ(pglicht::Budgets::load(f.path).payload_max_kb, 256);
  // 0 is the one value positive_int refuses that means something here.
  BudgetsFile off("[payload]\nmax_kb = 0\n");
  EXPECT_EQ(pglicht::Budgets::load(off.path).payload_max_kb, 0);
}

TEST(BudgetsTest, AFileOthersCanWriteIsRefused) {
#ifdef _WIN32
  GTEST_SKIP() << "Windows: the file's mode is not tested, as libpq does not test its own";
#endif
  // Limits another user can edit are limits another user can raise.
  BudgetsFile f("[analyze]\nmemory_percent = 10\n", 0666);
  try {
    pglicht::Budgets::load(f.path);
    ADD_FAILURE() << "a world-writable budgets file was accepted";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("chmod go-w"), std::string::npos) << e.what();
  }
  // Readable by others is fine: it holds no credentials.
  BudgetsFile ok("[analyze]\nmemory_percent = 10\n", 0644);
  EXPECT_NO_THROW(pglicht::Budgets::load(ok.path));
}

TEST(BudgetsTest, ResolutionOrderIsEnvironmentThenBesideTheConfigThenHome) {
  BudgetsFile beside("[analyze]\nmemory_percent = 20\n");
  const std::string config = beside.dir + "/connections.ini";

  // Where the default file is under a user's directory differs by system:
  // default_file knows, and is what main() uses too.
  const std::string home = fresh_temp_path("licht-home");
  const std::string in_home = pglicht::default_file(home, "budgets.ini");
  std::filesystem::create_directories(std::filesystem::path(in_home).parent_path());
  std::ofstream(in_home) << "[analyze]\n";

  using pglicht::Budgets;
  EXPECT_EQ(Budgets::resolve_path("/explicit.ini", config, home), "/explicit.ini");
  EXPECT_EQ(Budgets::resolve_path("", config, home), beside.path);
#ifdef _WIN32
  // Windows takes either separator: a file named with a backslash has its
  // budgets beside it too. Read to the last slash alone, this would look in
  // the directory above and fall through to the one under home.
  EXPECT_EQ(Budgets::resolve_path("", beside.dir + "\\connections.ini", home), beside.path);
#endif
  EXPECT_EQ(Budgets::resolve_path("", "/nowhere/connections.ini", home), in_home);
  EXPECT_EQ(Budgets::resolve_path("", "", "/nonexistent-home"), "");
  std::filesystem::remove_all(home);
}

// The ratios move what executes, and the answer says which file set them.
TEST_F(PostgresMCPServerTest, BudgetsFromTheFileChangeWhatIsExecuted) {
  BudgetTable t(test_url);

  // A 1GB sort against 1024 MB declared: refused at the built-in 10%...
  auto s = server_with_capacity(test_url, "1024", "4");
  json refused = s->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                       json{{"work_mem", "1GB"}}, "");
  EXPECT_FALSE(refused["analyzed"].get<bool>()) << refused.dump(2);

  // ...and executed once budgets.ini allows the whole of it.
  BudgetsFile f("[analyze]\nmemory_percent = 100\nvcpus_per_worker = 1\n");
  s->set_budgets(pglicht::Budgets::load(f.path));
  json allowed = s->call_explain_query("", t.sort_sql(), json::array(), true, 5000,
                                       json{{"work_mem", "1GB"}}, "");
  EXPECT_TRUE(allowed["analyzed"].get<bool>()) << allowed.dump(2);
  const auto& b = allowed["planning_environment"]["execution_budget"];
  EXPECT_EQ(b["budgets"]["source"], f.path) << b.dump(2);
  EXPECT_EQ(b["budgets"]["memory_percent"], 100);
  EXPECT_EQ(b["memory_budget_bytes"].get<long long>(), 1024LL * 1048576);
  EXPECT_NE(b["rule"].get<std::string>().find("100%"), std::string::npos) << b["rule"];

  // One worker per vCPU: four planned workers now fit in four vCPUs.
  json par = s->call_explain_query("", t.count_sql(), json::array(), true, 5000,
                                   parallel_settings(), "");
  EXPECT_EQ(par["planning_environment"]["execution_budget"]["workers_budget"].get<int>(), 4)
      << par.dump(2);
  EXPECT_TRUE(par["analyzed"].get<bool>()) << par.dump(2);
}

// The form the question is actually asked in: "why is it slow for the
// application". Removes the step where a human copies values out of
// hostCapacity.overrides by hand and gets one wrong.
TEST_F(PostgresMCPServerTest, PlanAsRoleTakesThePlannerSettingsAndReportsTheRest) {
  const std::string role = "licht_par_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\"");
    n.exec("ALTER ROLE \"" + role + "\" SET work_mem = '256MB'");
    // Not a planner setting: it must be reported as skipped, never applied and
    // never silently dropped.
    n.exec("ALTER ROLE \"" + role + "\" SET statement_timeout = '7s'");
  }

  json r = srv->call_explain_query("", "SELECT 1", json::array(), false, 0,
                                   json::object(), role);
  ASSERT_TRUE(r.contains("planning_environment")) << r.dump(2);
  auto& pe = r["planning_environment"];
  EXPECT_EQ(pe["from_role"].get<std::string>(), role);
  EXPECT_EQ(pe["applied"]["work_mem"], "256MB");

  // A per-database entry overrides the role-wide one -- that is the precedence
  // PostgreSQL gives ALTER ROLE ... IN DATABASE, and the first version of this
  // applied the entries in text order, under which "work_mem=1GB" sorted before
  // "work_mem=256MB" and the role-wide value won. 1GB is chosen because it
  // sorts FIRST as text: the test fails under the old order and passes only
  // when database-specific entries are applied last.
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    const std::string db = n.exec("SELECT current_database()")[0][0].as<std::string>();
    n.exec("ALTER ROLE \"" + role + "\" IN DATABASE \"" + db + "\" SET work_mem = '1GB'");
  }
  json db_r = srv->call_explain_query("", "SELECT 1", json::array(), false, 0,
                                      json::object(), role);
  ASSERT_TRUE(db_r.contains("planning_environment")) << db_r.dump(2);
  EXPECT_EQ(db_r["planning_environment"]["applied"]["work_mem"], "1GB")
      << db_r["planning_environment"].dump(2);
  bool skipped_timeout = false;
  for (const auto& sk : pe["skipped_from_role"])
    if (sk["name"] == "statement_timeout") {
      skipped_timeout = true;
      EXPECT_EQ(sk["reason"], "not a planner setting");
    }
  EXPECT_TRUE(skipped_timeout) << pe.dump(2);

  json gone = srv->call_explain_query("", "SELECT 1", json::array(), false, 0,
                                      json::object(), role + "_absent");
  ASSERT_TRUE(gone.contains("error")) << gone.dump(2);
  EXPECT_NE(gone["error"].get<std::string>().find("no such role"), std::string::npos);

  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

// A refused set_config is an SQL error, and an SQL error aborts the
// transaction. The first version caught it and carried on, so every later
// setting and the EXPLAIN itself failed with "current transaction is aborted"
// -- each reported as a refusal it was not. ALTER ROLE validates values as it
// stores them, so the only way to plant a bad one is to write the catalog row.
TEST_F(PostgresMCPServerTest, ARefusedRoleSettingDoesNotTakeThePlanDown) {
  const std::string role = "licht_bad_" + std::to_string(getpid());
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\"");
    // Role-wide entries are applied before this database's, so the bad value
    // goes role-wide and the good one per database: the good one is then
    // applied AFTER the failure, which is what the fix has to survive.
    n.exec("ALTER ROLE \"" + role + "\" SET work_mem = '64MB'");
    n.exec("UPDATE pg_db_role_setting SET setconfig = ARRAY['work_mem=bogus']"
           " WHERE setdatabase = 0 AND setrole = "
           "(SELECT oid FROM pg_roles WHERE rolname = " + n.quote(role) + ")");
    const std::string db = n.exec("SELECT current_database()")[0][0].as<std::string>();
    n.exec("ALTER ROLE \"" + role + "\" IN DATABASE \"" + db + "\" SET enable_seqscan = off");
  }

  json r = srv->call_explain_query("", "SELECT count(*) FROM grocery.users",
                                   json::array(), false, 0, json::object(), role);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  auto& pe = r["planning_environment"];
  EXPECT_EQ(pe["applied"]["enable_seqscan"], "off") << pe.dump(2);
  EXPECT_FALSE(pe["applied"].contains("work_mem")) << pe.dump(2);
  int refused = 0;
  for (const auto& sk : pe["skipped_from_role"])
    if (sk["reason"] == "the server refused the value") {
      ++refused;
      EXPECT_EQ(sk["name"], "work_mem");
      EXPECT_EQ(sk["value"], "bogus");
    }
  // Exactly the one that was bad -- not it plus everything that came after.
  EXPECT_EQ(refused, 1) << pe.dump(2);
  // And the value applied inside its savepoint is still in force when the plan
  // is built: RELEASE SAVEPOINT keeps a set_config(is_local) in the parent.
  ASSERT_TRUE(r["plan"][0].contains("Settings")) << r["plan"][0].dump(2);
  EXPECT_EQ(r["plan"][0]["Settings"]["enable_seqscan"], "off");

  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

// A tablespace is a SHARED object, so COMMENT ON TABLESPACE writes to
// pg_shdescription. listTablespaces read it through obj_description(), which
// reads pg_description, and therefore reported '' for every commented
// tablespace since the tool existed -- silence that reads as "no comment".
// Verified on PostgreSQL 18: obj_description gave NULL and shobj_description
// gave the text for the same tablespace.
TEST_F(PostgresMCPServerTest, TablespaceCommentsComeFromTheSharedCatalog) {
  pqxx::connection c(test_url);
  pqxx::nontransaction n(c);
  // pg_default always exists and is the one tablespace every cluster has.
  n.exec("COMMENT ON TABLESPACE pg_default IS 'licht test comment'");

  json r = srv->call_tablespaces();
  ASSERT_TRUE(r.contains("pg_default")) << r.dump(2);
  EXPECT_EQ(r["pg_default"]["description"].get<std::string>(), "licht test comment")
      << r["pg_default"].dump(2);

  n.exec("COMMENT ON TABLESPACE pg_default IS NULL");
}

// FOR TABLES IN SCHEMA is PostgreSQL 15. The members were never missing --
// pg_publication_tables resolves them either way -- but the DECLARATION was,
// and it decides what happens next: a table created later in a published
// schema joins by itself, one added to a table-list publication does not.
TEST_F(PostgresMCPServerTest, PublicationsSayWhichSchemasArePublishedWholesale) {
  pqxx::connection c(test_url);
  if (c.server_version() < 150000) GTEST_SKIP() << "FOR TABLES IN SCHEMA is PostgreSQL 15+";
  const std::string pub = "licht_pub_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE PUBLICATION " + pub + " FOR TABLES IN SCHEMA grocery");
  }
  json r = srv->call_publications();
  ASSERT_TRUE(r.contains(pub)) << r.dump(2);
  ASSERT_TRUE(r[pub].contains("schemas")) << r[pub].dump(2);
  std::vector<std::string> sch(r[pub]["schemas"].begin(), r[pub]["schemas"].end());
  EXPECT_NE(std::find(sch.begin(), sch.end(), "grocery"), sch.end()) << r[pub].dump(2);
  // The members are still resolved, which is what makes the declaration the
  // only thing that was missing.
  EXPECT_GT(r[pub]["table_count"].get<int>(), 0) << r[pub].dump(2);
  {
    pqxx::nontransaction n(c);
    n.exec("DROP PUBLICATION " + pub);
  }
}


// --- listOperators ---

TEST_F(PostgresMCPServerTest, ListOperatorsReturnsCustomOperator) {
  json result = srv->call_operators("grocery");
  ASSERT_TRUE(result.contains("#+#(integer,integer)"));
  auto& op = result["#+#(integer,integer)"];
  EXPECT_EQ(op["left_type"].get<std::string>(), "integer");
  EXPECT_EQ(op["right_type"].get<std::string>(), "integer");
  EXPECT_EQ(op["result_type"].get<std::string>(), "integer");
  EXPECT_NE(op["function"].get<std::string>().find("add_ints"), std::string::npos);
}

// --- listOperatorClasses ---

TEST_F(PostgresMCPServerTest, ListOperatorClassesReturnsBtreeInt4Ops) {
  json result = srv->call_operator_classes("pg_catalog");
  ASSERT_TRUE(result.contains("int4_ops (btree)"));
  auto& opc = result["int4_ops (btree)"];
  EXPECT_EQ(opc["access_method"].get<std::string>(), "btree");
  EXPECT_EQ(opc["input_type"].get<std::string>(), "integer");
  EXPECT_TRUE(opc["default"].get<bool>());
}

// --- listAccessMethods ---

TEST_F(PostgresMCPServerTest, ListAccessMethodsReturnsBtreeAndHeap) {
  json result = srv->call_access_methods();
  ASSERT_TRUE(result.contains("btree"));
  EXPECT_EQ(result["btree"]["type"].get<std::string>(), "index");
  ASSERT_TRUE(result.contains("heap"));
  EXPECT_EQ(result["heap"]["type"].get<std::string>(), "table");
}

// --- listCasts ---

TEST_F(PostgresMCPServerTest, ListCastsReturnsCustomCast) {
  json result = srv->call_casts();
  ASSERT_TRUE(result.contains("grocery.address->text"));
  auto& cast = result["grocery.address->text"];
  EXPECT_EQ(cast["context"].get<std::string>(), "assignment");
  EXPECT_EQ(cast["method"].get<std::string>(), "function");
  EXPECT_NE(cast["function"].get<std::string>().find("address_to_text"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, ListCastsExcludesBuiltinToBuiltinNoise) {
  json result = srv->call_casts();
  // bigint->smallint is a built-in-to-built-in cast; neither side is user-defined
  EXPECT_FALSE(result.contains("bigint->smallint"));
}

// --- listTextSearchConfigs ---

TEST_F(PostgresMCPServerTest, ListTextSearchConfigsReturnsCopiedConfig) {
  json result = srv->call_text_search_configs("grocery");
  ASSERT_TRUE(result.contains("simple_english"));
  auto& cfg = result["simple_english"];
  EXPECT_EQ(cfg["parser"].get<std::string>(), "default");
  ASSERT_TRUE(cfg["mappings"].is_object());
  EXPECT_TRUE(cfg["mappings"].contains("asciiword"));
}

// --- listSequences ---

TEST_F(PostgresMCPServerTest, ListSequencesReturnsSerialOwnedSequence) {
  json result = srv->call_sequences("grocery");
  ASSERT_TRUE(result.contains("users_id_seq"));
  auto& seq = result["users_id_seq"];
  EXPECT_TRUE(seq.contains("data_type"));
  EXPECT_TRUE(seq.contains("increment_by"));
  EXPECT_TRUE(seq.contains("cycle"));
  EXPECT_FALSE(seq["cycle"].get<bool>());
  ASSERT_TRUE(seq["owned_by"].is_string());
  EXPECT_EQ(seq["owned_by"].get<std::string>(), "users.id");
}

TEST_F(PostgresMCPServerTest, ListSequencesStandaloneSequenceHasNullOwnedBy) {
  json result = srv->call_sequences("grocery");
  ASSERT_TRUE(result.contains("order_number_seq"));
  auto& seq = result["order_number_seq"];
  EXPECT_EQ(seq["start_value"].get<int64_t>(), 100);
  EXPECT_EQ(seq["description"].get<std::string>(), "external order numbering");
  EXPECT_TRUE(seq["owned_by"].is_null());
}

TEST_F(PostgresMCPServerTest, ListSequencesUnknownSchemaReturnsEmpty) {
  json result = srv->call_sequences("does_not_exist");
  EXPECT_TRUE(result.empty());
}

// --- listExtensions ---

// What could be installed, on request. Without the argument the answer is
// what it always was -- every key an installed extension, no new field -- so
// nothing that reads it changes.
TEST_F(PostgresMCPServerTest, ListExtensionsCanAlsoListWhatIsAvailable) {
  json plain = srv->call_extensions();
  ASSERT_TRUE(plain.contains("plpgsql")) << plain.dump(2).substr(0, 300);
  for (const auto& [name, e] : plain.items())
    EXPECT_FALSE(e.contains("installed")) << name << " gained a field by default";

  json all = srv->call_extensions(true);
  size_t installed = 0, available = 0;
  for (const auto& [name, e] : all.items()) {
    ASSERT_TRUE(e.contains("installed")) << name;
    ASSERT_TRUE(e.contains("default_version")) << name;
    if (e["installed"] == true) {
      installed++;
      EXPECT_TRUE(plain.contains(name)) << name;
      EXPECT_TRUE(e.contains("version")) << name;
    } else {
      available++;
      EXPECT_FALSE(plain.contains(name)) << name;
      EXPECT_FALSE(e.contains("schema")) << name << ": not created, so it has no schema";
      EXPECT_TRUE(e["default_version"].is_string()) << name;
    }
  }
  EXPECT_EQ(installed, plain.size());
  // Against the catalog itself, whatever this server happens to package.
  pqxx::connection c(test_url);
  pqxx::work t(c);
  EXPECT_EQ(available, t.exec("SELECT count(*) FROM pg_available_extensions "
                              "WHERE installed_version IS NULL").at(0).at(0).as<size_t>());
  // Any role may read the view, which is what lets checkPrivileges use it.
  EXPECT_TRUE(t.exec("SELECT has_table_privilege('public', 'pg_catalog.pg_available_extensions', "
                     "'SELECT')").at(0).at(0).as<bool>());

  // And through the dispatch, where the argument is read.
  json viaRpc = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
      {"params", {{"name", "listExtensions"}, {"arguments", {{"available", true}}}}}});
  ASSERT_TRUE(viaRpc.contains("result")) << viaRpc.dump().substr(0, 300);
  EXPECT_NE(viaRpc.dump().find("default_version"), std::string::npos);
}

// A tool denied for a missing extension says how far away the extension is.
TEST_F(PostgresMCPServerTest, CheckPrivilegesSaysWhetherAMissingExtensionIsAvailable) {
  json p = srv->call_check_privileges();
  ASSERT_TRUE(p.contains("denied")) << p.dump(2).substr(0, 400);
  for (const auto& d : p["denied"]) {
    const std::string why = d.value("reason", "");
    if (why.find("extension is not installed") == std::string::npos) continue;
    const bool here = why.find("available on this server: CREATE EXTENSION") != std::string::npos;
    const bool absent = why.find("files are not on this server") != std::string::npos;
    EXPECT_TRUE(here != absent) << why;
  }
}

TEST_F(PostgresMCPServerTest, ListExtensionsReturnsKnownExtension) {
  json result = srv->call_extensions();
  EXPECT_TRUE(result.is_object());
  ASSERT_TRUE(result.contains("plpgsql"));
  auto& ext = result["plpgsql"];
  EXPECT_TRUE(ext.contains("version"));
  EXPECT_TRUE(ext.contains("schema"));
  EXPECT_TRUE(ext.contains("relocatable"));
  EXPECT_TRUE(ext.contains("description"));
}

// --- rowScatter ---

namespace {
// 200,000 rows in id order. `scattered` cycles through 50 values, so each one
// is on every page; `clustered` changes every 4,000 rows, so each one is on a
// handful of adjacent pages. The same 4,000 rows per value either way, which
// is the whole point: correlation aside, only the pages differ.
void seed_scatter(const std::string& url) {
  pqxx::connection c(url);
  pqxx::work t(c);
  t.exec("DROP TABLE IF EXISTS grocery.scatter");
  t.exec("CREATE TABLE grocery.scatter (id int, scattered int, clustered int, label text)");
  t.exec("INSERT INTO grocery.scatter SELECT g, g % 50, g / 4000, 'it''s ' || (g % 5) "
         "FROM generate_series(0, 199999) AS g");
  t.exec("ANALYZE grocery.scatter");
  t.commit();
}
}  // namespace

// A character(4) column is "character" to regtype, and '8105'::character is
// character(1): the value was cut to '8' and the answer was zero rows on zero
// pages, with no error, for exactly the columns a table is clustered on.
TEST_F(PostgresMCPServerTest, RowScatterComparesAFixedWidthValueWhole) {
  {
    pqxx::connection c(test_url);
    pqxx::work t(c);
    t.exec("DROP TABLE IF EXISTS grocery.scatter_fixed");
    t.exec("CREATE TABLE grocery.scatter_fixed (id int, city character(4), "
           "padded character(6), flags bit(4), vflags bit varying(8), codes character(2)[])");
    t.exec("INSERT INTO grocery.scatter_fixed SELECT g, lpad((8100 + g % 10)::text, 4, '0'), "
           "'ab', (g % 16)::bit(4), (g % 16)::bit(4), ARRAY['SP', 'RJ'] "
           "FROM generate_series(0, 19999) AS g");
    t.exec("ANALYZE grocery.scatter_fixed");
    t.commit();
  }
  json city = srv->call_row_scatter("grocery", "scatter_fixed", "city", "8105", true);
  ASSERT_FALSE(city.contains("error")) << city.dump(2);
  EXPECT_EQ(city["rows"], 2000) << city.dump(2);
  EXPECT_GT(city["pages"].get<long long>(), 0) << city.dump(2);

  // Not cut to its first four characters either: nothing is stored as this.
  json longer = srv->call_row_scatter("grocery", "scatter_fixed", "city", "81057", true);
  ASSERT_FALSE(longer.contains("error")) << longer.dump(2);
  EXPECT_EQ(longer["rows"], 0) << longer.dump(2);
  // A value shorter than the column compares the way character does, the
  // padding ignored.
  json padded = srv->call_row_scatter("grocery", "scatter_fixed", "padded", "ab", true);
  EXPECT_EQ(padded["rows"], 20000) << padded.dump(2);

  json bits = srv->call_row_scatter("grocery", "scatter_fixed", "flags", "1010", true);
  ASSERT_FALSE(bits.contains("error")) << bits.dump(2);
  EXPECT_EQ(bits["rows"], 1250) << bits.dump(2);
  json vbits = srv->call_row_scatter("grocery", "scatter_fixed", "vflags", "1010", true);
  EXPECT_EQ(vbits["rows"], 1250) << vbits.dump(2);
  json codes = srv->call_row_scatter("grocery", "scatter_fixed", "codes", "{SP,RJ}", true);
  ASSERT_FALSE(codes.contains("error")) << codes.dump(2);
  EXPECT_EQ(codes["rows"], 20000) << codes.dump(2);

  // The sampled form reads the same column and agrees with the exact one.
  json sampled = srv->call_row_scatter("grocery", "scatter_fixed", "city", json(), false, 0, 100);
  ASSERT_FALSE(sampled.contains("error")) << sampled.dump(2);
  bool found = false;
  for (const auto& v : sampled["values"])
    if (v["value"] == "8105") {
      found = true;
      EXPECT_EQ(v["sampled_rows"], 2000) << v.dump(2);
      EXPECT_EQ(v["sampled_pages_with_value"], city["pages"]) << v.dump(2);
    }
  EXPECT_TRUE(found) << sampled.dump(2);
  // A value shorter than its column is stored padded, and is still found.
  json wide = srv->call_row_scatter("grocery", "scatter_fixed", "padded", json(), false, 0, 100);
  ASSERT_FALSE(wide.contains("error")) << wide.dump(2);
  ASSERT_EQ(wide["values"].size(), 1u) << wide.dump(2);
  EXPECT_EQ(wide["values"][0]["sampled_rows"], 20000) << wide.dump(2);

  pqxx::connection c(test_url);
  pqxx::nontransaction n(c);
  n.exec("DROP TABLE grocery.scatter_fixed");
}

// What physical_order_correlation cannot say: what being out of order costs.
TEST_F(PostgresMCPServerTest, RowScatterMeasuresPagesTouchedAgainstPagesNeeded) {
  seed_scatter(test_url);
  json far = srv->call_row_scatter("grocery", "scatter", "scattered", 7, true);
  json near = srv->call_row_scatter("grocery", "scatter", "clustered", 7, true);
  ASSERT_FALSE(far.contains("error")) << far.dump(2);
  ASSERT_FALSE(near.contains("error")) << near.dump(2);
  EXPECT_EQ(far["mode"], "exact");
  EXPECT_EQ(far["rows"], 4000);
  EXPECT_EQ(near["rows"], 4000);
  EXPECT_EQ(far["capped"], false);
  const long long table_pages = far["table_pages"].get<long long>();
  ASSERT_GT(table_pages, 500);
  // One row in fifty, on (nearly) every page of the table...
  EXPECT_GE(far["pages"].get<long long>(), table_pages * 9 / 10) << far.dump(2);
  EXPECT_GT(far["scatter_ratio"].get<double>(), 20.0) << far.dump(2);
  // ...and the same number of rows, adjacent, on about as many pages as they fill.
  EXPECT_LE(near["pages"].get<long long>(), near["pages_if_packed"].get<long long>() + 2) << near.dump(2);
  EXPECT_LT(near["scatter_ratio"].get<double>(), 1.5) << near.dump(2);
  EXPECT_EQ(far["pages_if_packed"], near["pages_if_packed"]);
  // Counts only: nothing of the value or the rows comes back.
  EXPECT_FALSE(far.contains("value"));
  EXPECT_FALSE(far.contains("values"));

  // The cap is a stated lower bound, not a silent one.
  json capped = srv->call_row_scatter("grocery", "scatter", "scattered", 7, true, 100);
  EXPECT_EQ(capped["rows"], 100);
  EXPECT_EQ(capped["capped"], true);
  EXPECT_NE(capped["note"].get<std::string>().find("lower bounds"), std::string::npos);

  // Other types go through the column's own input function, quotes and all.
  json label = srv->call_row_scatter("grocery", "scatter", "label", "it's 3", true);
  EXPECT_EQ(label["rows"], 40000) << label.dump(2);
  json none = srv->call_row_scatter("grocery", "scatter", "label", nullptr, true);
  EXPECT_EQ(none["rows"], 0) << none.dump(2);
  EXPECT_TRUE(none["scatter_ratio"].is_null());
  json bad = srv->call_row_scatter("grocery", "scatter", "scattered", "seven", true);
  ASSERT_TRUE(bad.contains("error")) << bad.dump(2);
  EXPECT_NE(bad["error"].get<std::string>().find("not a valid integer"), std::string::npos) << bad.dump(2);

  // Through the dispatch, where a JSON number is the value.
  json rpc = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
      {"params", {{"name", "rowScatter"},
                  {"arguments", {{"schema", "grocery"}, {"table", "scatter"},
                                 {"column", "scattered"}, {"value", 7}}}}}});
  ASSERT_TRUE(rpc.contains("result")) << rpc.dump().substr(0, 300);
  EXPECT_NE(rpc.dump().find("scatter_ratio"), std::string::npos);
}

// The sampled form is an estimate, so it is held to the exact one: at 100
// percent they must agree to the row and the page, and at 10 percent the
// ratio must still tell a scattered column from a clustered one.
TEST_F(PostgresMCPServerTest, RowScatterSampledAgreesWithTheExactCount) {
  seed_scatter(test_url);
  json exact = srv->call_row_scatter("grocery", "scatter", "scattered", 7, true);
  json whole = srv->call_row_scatter("grocery", "scatter", "scattered", json(), false, 0, 100.0);
  ASSERT_FALSE(whole.contains("error")) << whole.dump(2);
  EXPECT_EQ(whole["mode"], "sampled");
  EXPECT_EQ(whole["sampled_rows"], 200000);
  EXPECT_EQ(whole["sampled_pages"], exact["table_pages"]);
  ASSERT_FALSE(whole["values"].empty()) << whole.dump(2);
  EXPECT_LE(whole["values"].size(), 10u);
  bool found = false;
  for (const auto& v : whole["values"]) {
    // Every value here is one pg_stats already lists for the column.
    EXPECT_TRUE(v["frequency"].is_number()) << v.dump();
    EXPECT_EQ(v["sampled_rows"], 4000) << v.dump();
    if (v["value"] != "7") continue;
    found = true;
    EXPECT_EQ(v["sampled_pages_with_value"], exact["pages"]) << v.dump();
    EXPECT_EQ(v["estimated_pages"], exact["pages"]) << v.dump();
    EXPECT_EQ(v["estimated_rows"], 4000) << v.dump();
  }
  // 7 is one of fifty equally common values and need not be among the ten
  // listed; the agreement is checked on whichever is.
  if (!found) {
    const json& v = whole["values"][0];
    json one = srv->call_row_scatter("grocery", "scatter", "scattered",
                                     std::stoi(v["value"].get<std::string>()), true);
    EXPECT_EQ(v["sampled_pages_with_value"], one["pages"]) << v.dump() << one.dump();
  }

  json tenth = srv->call_row_scatter("grocery", "scatter", "scattered", json(), false, 0, 10.0);
  ASSERT_FALSE(tenth["values"].empty()) << tenth.dump(2);
  ASSERT_GT(tenth["sampled_pages"].get<long long>(), 20) << tenth.dump(2);
  const double want = exact["scatter_ratio"].get<double>();
  for (const auto& v : tenth["values"]) {
    EXPECT_GT(v["share_of_pages_percent"].get<double>(), 90.0) << v.dump();
    EXPECT_NEAR(v["scatter_ratio"].get<double>(), want, want * 0.35) << v.dump();
  }
  json packed = srv->call_row_scatter("grocery", "scatter", "clustered", json(), false, 0, 10.0);
  for (const auto& v : packed["values"]) {
    if (v["sampled_rows"].get<long long>() < 200) continue;   // too few to judge
    EXPECT_LT(v["scatter_ratio"].get<double>(), 2.0) << v.dump();
    EXPECT_LT(v["share_of_pages_percent"].get<double>(), 15.0) << v.dump();
  }
  // A unique column has no common values, and the answer says there is
  // nothing to measure rather than returning an empty list in silence.
  json unique = srv->call_row_scatter("grocery", "scatter", "id", json(), false);
  EXPECT_TRUE(unique["values"].empty()) << unique.dump(2);
  EXPECT_NE(unique["note"].get<std::string>().find("nothing to measure"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, RowScatterRefusalsSayWhatToDoInstead) {
  json r = srv->call_row_scatter("grocery", "no_such_table", "x", 1, true);
  EXPECT_NE(r["error"].get<std::string>().find("no relation named"), std::string::npos) << r.dump(2);
  r = srv->call_row_scatter("grocery", "users", "no_such_column", 1, true);
  EXPECT_NE(r["error"].get<std::string>().find("has no column"), std::string::npos) << r.dump(2);
  r = srv->call_row_scatter("grocery", "index_parted", "id", 1, true);
  EXPECT_NE(r["error"].get<std::string>().find("partitioned table"), std::string::npos) << r.dump(2);
  EXPECT_NE(r["hint"].get<std::string>().find("partition"), std::string::npos);
  r = srv->call_row_scatter("grocery", "ams_btree", "id", 1, true);
  EXPECT_NE(r["error"].get<std::string>().find("is not a table"), std::string::npos) << r.dump(2);
  EXPECT_THROW(srv->call_row_scatter("grocery", "users", "id", json::array({1}), true), std::runtime_error);
  EXPECT_THROW(srv->call_row_scatter("grocery", "users", "id", json(), false, 0, 250.0), std::runtime_error);
}

// --- databaseSize ---

TEST_F(PostgresMCPServerTest, DatabaseSizeReturnsDatabaseNameAndSize) {
  json result = srv->call_database_size();
  EXPECT_TRUE(result.is_object());
  EXPECT_TRUE(result.contains("database"));
  EXPECT_TRUE(result.contains("size"));
  EXPECT_FALSE(result["database"].get<std::string>().empty());
  EXPECT_GT(result["size"].get<int64_t>(), 0);
}

// --- currentActivity ---

TEST_F(PostgresMCPServerTest, ActivityReturnsOtherBackends) {
  json result = srv->call_activity();
  EXPECT_TRUE(result.is_object());
  EXPECT_GT(result.size(), 0u); // admin_conn's backend is visible even if idle
  for (auto& [pid, entry] : result.items()) {
    EXPECT_TRUE(entry.contains("backend_type"));
    EXPECT_TRUE(entry.contains("state"));
    EXPECT_TRUE(entry.contains("query"));
    break;
  }
}

// --- currentLocks ---

TEST_F(PostgresMCPServerTest, LocksShowsHeldLockFromAnotherConnection) {
  pqxx::connection lock_conn(test_url);
  pqxx::work lock_txn(lock_conn);
  lock_txn.exec("LOCK TABLE grocery.users IN ACCESS EXCLUSIVE MODE");

  json result = srv->call_locks();
  // 4.0.0: the rows are under "locks" -- a top-level array cannot be a
  // structuredContent payload.
  ASSERT_TRUE(result.is_object());
  ASSERT_TRUE(result.contains("locks"));
  ASSERT_TRUE(result["locks"].is_array());

  bool found = false;
  for (auto& lock : result["locks"]) {
    if (lock.contains("relation") && !lock["relation"].is_null() &&
        lock["relation"].get<std::string>() == "grocery.users" &&
        lock["granted"].get<bool>()) {
      found = true;
      EXPECT_EQ(lock["mode"].get<std::string>(), "AccessExclusiveLock");
      break;
    }
  }
  EXPECT_TRUE(found);

  lock_txn.abort();
}

// --- replicationSlots ---

TEST_F(PostgresMCPServerTest, ReplicationSlotsReturnsEmptyWhenNoneConfigured) {
  // The rig's primary publishes to the logical subscriber, so it legitimately
  // carries a slot there. The empty case is still worth pinning -- "no slots"
  // must be {} rather than null or an error -- so it is asserted wherever the
  // subscriber rig is not in play, and the populated case gets its own test.
  if (std::getenv("SUBSCRIBER_URL"))
    GTEST_SKIP() << "this server publishes to the rig's logical subscriber; "
                    "see ReplicationSlotsReportsTheLogicalSlotOfASubscriber";
  json result = srv->call_replication_slots();
  EXPECT_TRUE(result.empty());
}

TEST_F(PostgresMCPServerTest, ReplicationSlotsReportsTheLogicalSlotOfASubscriber) {
  // Before the rig grew a logical subscriber there was no slot anywhere in it,
  // so replicationSlots was only ever tested returning nothing. This is the
  // populated half, and it is also where the byte lag that subscriptionStats
  // deliberately does not report actually lives.
  if (!std::getenv("SUBSCRIBER_URL"))
    GTEST_SKIP() << "no SUBSCRIBER_URL; run cpp/test/run-pooled-tests.sh";

  json slots = srv->call_replication_slots();
  ASSERT_TRUE(slots.contains("lr_sub")) << slots.dump(2);
  const auto& s = slots["lr_sub"];
  EXPECT_EQ(s["slot_type"], "logical");
  EXPECT_EQ(s["plugin"], "pgoutput");
  // A logical slot names the database it decodes; a physical one does not.
  EXPECT_EQ(s["database"], "pglicht");
  EXPECT_TRUE(s.contains("retained_wal_bytes"))
      << "the publisher-side lag figure is the one a subscriber cannot compute";
}

// --- databaseStats ---

TEST_F(PostgresMCPServerTest, DatabaseStatsIncludesCurrentDatabase) {
  json result = srv->call_database_stats();
  ASSERT_TRUE(result.contains(test_dbname));
  auto& stats = result[test_dbname];
  EXPECT_TRUE(stats.contains("numbackends"));
  EXPECT_TRUE(stats.contains("xact_commit"));
  EXPECT_TRUE(stats.contains("deadlocks"));
  EXPECT_GE(stats["numbackends"].get<int>(), 1); // srv's own connection
}

// --- statementStats ---

TEST_F(PostgresMCPServerTest, StatementStatsReturnsHintWhenNotInstalled) {
  json result = srv->call_statement_stats(20);
  // The fixture's database never creates the extension. Whether the library
  // is preloaded depends on the server -- the rig preloads it -- and the
  // answer must say which, since the two have different fixes: CREATE
  // EXTENSION alone, or a restart first.
  ASSERT_TRUE(result.contains("error"));
  EXPECT_TRUE(result.contains("hint"));
  EXPECT_EQ(result.value("extension_created", json()), false) << result.dump(2);
  if (result.value("library_loaded", json()) == json(true)) {
    EXPECT_EQ(result["error"].get<std::string>(),
              "pg_stat_statements is preloaded but not created in this database");
    EXPECT_EQ(result["hint"].get<std::string>().find("shared_preload_libraries"), std::string::npos);
  } else {
    EXPECT_EQ(result["error"].get<std::string>(), "pg_stat_statements is not installed");
  }
}

// --- tableBloat ---

TEST_F(PostgresMCPServerTest, TableBloatApproxReturnsExpectedFields) {
  json result = srv->call_table_bloat("grocery", "users", false);
  EXPECT_EQ(result["method"].get<std::string>(), "approx");
  EXPECT_TRUE(result.contains("table_len"));
  EXPECT_TRUE(result.contains("scanned_percent"));
  EXPECT_TRUE(result.contains("tuple_count"));
  EXPECT_TRUE(result.contains("dead_tuple_percent"));
  EXPECT_TRUE(result.contains("free_percent"));
}

TEST_F(PostgresMCPServerTest, TableBloatExactReturnsExpectedFields) {
  json result = srv->call_table_bloat("grocery", "users", true);
  EXPECT_EQ(result["method"].get<std::string>(), "exact");
  EXPECT_FALSE(result.contains("scanned_percent")); // exact scans the whole table
  EXPECT_TRUE(result.contains("table_len"));
  EXPECT_TRUE(result.contains("tuple_count"));
  EXPECT_TRUE(result.contains("dead_tuple_percent"));
  EXPECT_TRUE(result.contains("free_percent"));
}

TEST_F(PostgresMCPServerTest, TableBloatUnknownTableReturnsEmpty) {
  json result = srv->call_table_bloat("grocery", "does_not_exist", false);
  EXPECT_TRUE(result.empty());
}

// --- indexBloat ---
//
// pgstattuple lives in the "extensions" schema in this fixture (see
// SetUpTestSuite), so every one of these also exercises schema qualification:
// none of the three functions is reachable through the default search_path.

TEST_F(PostgresMCPServerTest, IndexBloatBtreeReturnsPgstatindexFields) {
  json r = srv->call_index_bloat("grocery", "ams_btree");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["access_method"].get<std::string>(), "btree");
  EXPECT_EQ(r["index"].get<std::string>(), "ams_btree");
  EXPECT_EQ(r["table"].get<std::string>(), "index_ams");
  EXPECT_EQ(r["schema"].get<std::string>(), "grocery");
  for (const char* f : {"version", "tree_level", "root_block_no", "internal_pages",
                        "leaf_pages", "empty_pages", "deleted_pages",
                        "avg_leaf_density", "leaf_fragmentation"})
    EXPECT_TRUE(r.contains(f)) << f << " missing from " << r.dump(2);
  EXPECT_GT(r["index_size"].get<long long>(), 0);
  EXPECT_GT(r["leaf_pages"].get<long long>(), 0);
  // GIN-only fields must not leak onto a btree result.
  EXPECT_FALSE(r.contains("pending_pages"));
  EXPECT_FALSE(r.contains("fastupdate"));
}

TEST_F(PostgresMCPServerTest, IndexBloatGinReturnsPendingListWithItsBounds) {
  json r = srv->call_index_bloat("grocery", "ams_gin");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["access_method"].get<std::string>(), "gin");
  ASSERT_TRUE(r.contains("pending_pages")) << r.dump(2);
  ASSERT_TRUE(r.contains("pending_tuples"));
  EXPECT_TRUE(r.contains("version"));
  EXPECT_GE(r["pending_pages"].get<long long>(), 0);

  // pending_pages is only interpretable against the settings that bound it,
  // so the tool reports them alongside; both were set explicitly on this index.
  EXPECT_EQ(r["fastupdate"].get<std::string>(), "on");
  EXPECT_EQ(r["pending_list_limit_kb"].get<std::string>(), "128");

  // btree-only fields must not leak onto a GIN result.
  EXPECT_FALSE(r.contains("leaf_fragmentation"));
  EXPECT_FALSE(r.contains("avg_leaf_density"));
}

TEST_F(PostgresMCPServerTest, IndexBloatHashReturnsBucketAndOverflowPages) {
  json r = srv->call_index_bloat("grocery", "ams_hash");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["access_method"].get<std::string>(), "hash");
  for (const char* f : {"version", "bucket_pages", "overflow_pages", "bitmap_pages",
                        "unused_pages", "live_items", "dead_items", "free_percent"})
    EXPECT_TRUE(r.contains(f)) << f << " missing from " << r.dump(2);
  EXPECT_GT(r["bucket_pages"].get<long long>(), 0);
  EXPECT_FALSE(r.contains("leaf_pages"));
}

// The point of resolving the access method from the catalog: a gist index
// must produce a stated answer naming what is supported, not the bare
// "relation is not a btree index" that pgstatindex would raise.
// A GiST index has no pgstat*index function, and through 4.6 it was refused
// as unsupported. pgstattuple(regclass) reads one. WITHOUT OVERLAPS keys are
// GiST, so on a temporal model these are the largest indexes there are.
TEST_F(PostgresMCPServerTest, IndexBloatGistReturnsTupleLevelFigures) {
  json r = srv->call_index_bloat("grocery", "ams_gist");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["access_method"].get<std::string>(), "gist");
  EXPECT_EQ(r["source"].get<std::string>(), "pgstattuple");
  for (const char* f : {"table_len", "tuple_count", "dead_tuple_count", "free_space"}) {
    ASSERT_TRUE(r.contains(f)) << f << r.dump(2);
    EXPECT_TRUE(r[f].is_number_integer()) << f;
  }
  for (const char* f : {"tuple_percent", "dead_tuple_percent", "free_percent"})
    EXPECT_TRUE(r[f].is_number()) << f << r.dump(2);
  EXPECT_GT(r["table_len"].get<long long>(), 0);
  // The page-level fields of another access method must not appear as zeros.
  EXPECT_FALSE(r.contains("leaf_fragmentation")) << r.dump(2);
  EXPECT_NE(r["note"].get<std::string>().find("tuple-level"), std::string::npos);
  // The other access methods say which function answered too.
  EXPECT_EQ(srv->call_index_bloat("grocery", "ams_btree")["source"], "pgstatindex");
}

// spgist and brin are refused by pgstattuple itself, which is the premise of
// not falling back for them -- checked here against the server, not assumed.
TEST_F(PostgresMCPServerTest, IndexBloatUnsupportedAccessMethodIsNamed) {
  for (const char* am : {"spgist", "brin"}) {
    const std::string idx = std::string("ams_") + am;
    json r = srv->call_index_bloat("grocery", idx);
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find(am), std::string::npos) << r.dump(2);
    EXPECT_EQ(r["access_method"].get<std::string>(), am);
    ASSERT_TRUE(r.contains("hint"));
    EXPECT_NE(r["hint"].get<std::string>().find("pageinspect"), std::string::npos);

    pqxx::connection c(test_url);
    pqxx::work t(c);
    const std::string sch = t.exec("SELECT n.nspname FROM pg_extension e JOIN pg_namespace n "
                                   "ON n.oid = e.extnamespace WHERE e.extname = 'pgstattuple'")
                              .at(0).at(0).as<std::string>();
    EXPECT_THROW(t.exec("SELECT * FROM " + sch + ".pgstattuple('grocery." + idx + "'::regclass)"),
                 pqxx::sql_error) << am << " is readable after all";
  }
}

TEST_F(PostgresMCPServerTest, IndexBloatPartitionedIndexHasNoStorageOfItsOwn) {
  json r = srv->call_index_bloat("grocery", "parted_id_idx");
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("partitioned index"), std::string::npos);
  EXPECT_TRUE(r.contains("hint"));
}

TEST_F(PostgresMCPServerTest, IndexBloatOnATableSaysToUseTableBloat) {
  json r = srv->call_index_bloat("grocery", "users");
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("is not an index"), std::string::npos);
  EXPECT_NE(r["hint"].get<std::string>().find("tableBloat"), std::string::npos);
}

// An unknown name is a stated result, not an exception -- and an unknown
// schema must behave the same, which a ::regnamespace cast would not.
TEST_F(PostgresMCPServerTest, IndexBloatUnknownIndexAndSchemaAreReportedNotThrown) {
  json r = srv->call_index_bloat("grocery", "does_not_exist");
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("no relation named"), std::string::npos);

  json s = srv->call_index_bloat("no_such_schema", "does_not_exist");
  ASSERT_TRUE(s.contains("error")) << s.dump(2);
  EXPECT_NE(s["error"].get<std::string>().find("no relation named"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, IndexBloatIsRegisteredAsATool) {
  json tools = srv->call_tools_list();
  bool found = false;
  for (const auto& t : tools)
    if (t.value("name", "") == "indexBloat") found = true;
  EXPECT_TRUE(found) << "indexBloat missing from tools/list";
}

// --- currentActivity enrichment ---

TEST_F(PostgresMCPServerTest, ActivityCarriesQueryIdAsTextForExplainQuery) {
  // query_id is the join key from a running statement to statementStats and
  // explainQuery. It must be text: a 64-bit value does not survive JSON
  // number precision, and explainQuery takes it as a string.
  pqxx::connection other(test_url);
  pqxx::work t(other);
  t.exec("SELECT pg_sleep(0)");

  json r = srv->call_activity();
  ASSERT_TRUE(r.is_object());

  bool saw_backend = false;
  for (auto& [pid, b] : r.items()) {
    (void)pid;
    ASSERT_TRUE(b.contains("query_id")) << b.dump(2);
    EXPECT_TRUE(b["query_id"].is_string() || b["query_id"].is_null());
    EXPECT_TRUE(b.contains("leader_pid"));
    EXPECT_TRUE(b.contains("backend_xid"));
    EXPECT_TRUE(b.contains("backend_xmin"));
    EXPECT_TRUE(b.contains("xact_duration_s"));
    EXPECT_TRUE(b.contains("query_duration_s"));
    saw_backend = true;
  }
  EXPECT_TRUE(saw_backend);
  t.abort();
}

TEST_F(PostgresMCPServerTest, ActivityDescribesWaitEventsOnPg17AndLater) {
  json r = srv->call_activity();
  const bool expected = pg_server_version_num(test_url) >= 170000;
  bool found = false;
  for (auto& [pid, b] : r.items()) {
    (void)pid;
    if (b.contains("wait_event_description")) found = true;
  }
  // pg_wait_events, the source of the descriptions, is PostgreSQL 17+.
  EXPECT_EQ(found, expected);
}

TEST_F(PostgresMCPServerTest, ActivityFiltersByPidAndState) {
  pqxx::connection other(test_url);
  pqxx::work t(other);
  int pid = t.exec("SELECT pg_backend_pid()")[0][0].as<int>();

  json r = srv->call_activity(pid, "", 0, "");
  ASSERT_EQ(r.size(), 1u) << r.dump(2);
  ASSERT_TRUE(r.contains(std::to_string(pid)));

  // A state that backend cannot be in, so the filter must exclude it rather
  // than being ignored.
  json none = srv->call_activity(pid, "", 0, "no such state");
  EXPECT_TRUE(none.is_object());
  EXPECT_TRUE(none.empty()) << none.dump(2);

  t.abort();
}

TEST_F(PostgresMCPServerTest, ActivityFiltersByMinDuration) {
  pqxx::connection other(test_url);
  pqxx::work t(other);
  int pid = t.exec("SELECT pg_backend_pid()")[0][0].as<int>();

  // That backend is idle in transaction with a query that finished instantly,
  // so an hour-long threshold must not match it. This is the regression guard
  // for measuring duration off a stale query_start.
  json r = srv->call_activity(pid, "", 3600, "");
  EXPECT_TRUE(r.empty()) << r.dump(2);

  // And a zero-ish threshold does match, so the filter is not simply broken.
  json any = srv->call_activity(pid, "", 0, "");
  EXPECT_FALSE(any.empty());

  t.abort();
}

TEST_F(PostgresMCPServerTest, ActivityFilterExcludesUnrelatedBackends) {
  pqxx::connection a(test_url), b(test_url);
  pqxx::work ta(a), tb(b);
  int pid_a = ta.exec("SELECT pg_backend_pid()")[0][0].as<int>();
  int pid_b = tb.exec("SELECT pg_backend_pid()")[0][0].as<int>();
  ASSERT_NE(pid_a, pid_b);

  json r = srv->call_activity(pid_a, "", 0, "");
  EXPECT_TRUE(r.contains(std::to_string(pid_a)));
  EXPECT_FALSE(r.contains(std::to_string(pid_b))) << r.dump(2);

  ta.abort();
  tb.abort();
}

// --- currentLocks blocking chain ---

TEST_F(PostgresMCPServerTest, LocksResolveTheTransitiveBlockingChain) {
  // holder takes the table; waiter then asks for a conflicting lock and
  // blocks. Asking about the waiter must surface the holder, which is the
  // whole point: a flat lock dump makes you reconstruct that yourself.
  pqxx::connection holder(test_url);
  pqxx::work hold(holder);
  hold.exec("LOCK TABLE grocery.users IN ACCESS EXCLUSIVE MODE");
  int holder_pid = hold.exec("SELECT pg_backend_pid()")[0][0].as<int>();

  pqxx::connection waiter(test_url);
  pqxx::work wait_txn(waiter);
  int waiter_pid = wait_txn.exec("SELECT pg_backend_pid()")[0][0].as<int>();

  pqxx::pipeline p(wait_txn);
  p.insert("LOCK TABLE grocery.users IN ACCESS EXCLUSIVE MODE");

  json chain;
  for (int i = 0; i < 40 && chain.is_null(); i++) {
    json r = srv->call_locks(waiter_pid);
    if (!r.is_object() || !r["locks"].is_array()) continue;
    for (const auto& l : r["locks"]) {
      if (l.contains("chain_depth") && l["chain_depth"].get<int>() > 0) chain = r["locks"];
    }
  }

  // Release the holder so the waiter can proceed, whatever the assertions do.
  hold.abort();
  try {
    p.complete();
  } catch (const pqxx::sql_error&) {
  }
  wait_txn.abort();

  if (chain.is_null()) GTEST_SKIP() << "the lock wait could not be observed";

  bool saw_waiter = false, saw_holder = false;
  for (const auto& l : chain) {
    int pid = l["pid"].get<int>();
    if (pid == waiter_pid) {
      saw_waiter = true;
      EXPECT_EQ(l["chain_depth"].get<int>(), 0);
    }
    if (pid == holder_pid) {
      saw_holder = true;
      // Depth 1: one hop up the chain from the backend asked about.
      EXPECT_EQ(l["chain_depth"].get<int>(), 1);
    }
    // Nothing outside the chain may appear.
    EXPECT_TRUE(pid == waiter_pid || pid == holder_pid) << l.dump(2);
  }
  EXPECT_TRUE(saw_waiter) << chain.dump(2);
  EXPECT_TRUE(saw_holder) << chain.dump(2);
}

// --- replicationSlots enrichment ---

TEST_F(PostgresMCPServerTest, ReplicationSlotsReportsWalStatusAndSpillCounters) {
  pqxx::connection c(test_url);
  {
    pqxx::nontransaction n(c);
    n.exec("SELECT pg_create_physical_replication_slot('pg_licht_probe_slot')");
  }
  // Dropped however the test ends. Through 4.7 the drop was the last
  // statement, so a failed ASSERT left the slot behind, and on that server
  // the next run failed here at creation and in
  // ReplicationSlotsReturnsEmptyWhenNoneConfigured.
  struct Drop {
    pqxx::connection& c;
    ~Drop() {
      try {
        pqxx::nontransaction n(c);
        n.exec("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
               " WHERE slot_name = 'pg_licht_probe_slot'");
      } catch (...) {}
    }
  } drop_slot{c};

  json r = srv->call_replication_slots();
  ASSERT_TRUE(r.contains("pg_licht_probe_slot")) << r.dump(2);
  auto& s = r["pg_licht_probe_slot"];
  EXPECT_EQ(s["slot_type"].get<std::string>(), "physical");
  // wal_status is the verdict that retained_wal_bytes only hints at:
  // 'extended' is past max_wal_size, 'lost' means the slot is unusable.
  EXPECT_TRUE(s.contains("wal_status"));
  EXPECT_TRUE(s.contains("safe_wal_size"));
  EXPECT_TRUE(s.contains("two_phase"));
  // From pg_stat_replication_slots, a different view: logical decoding
  // spilling to disk is invisible in the slot's own row.
  EXPECT_TRUE(s.contains("spill_txns"));
  EXPECT_TRUE(s.contains("spill_bytes"));
  EXPECT_TRUE(s.contains("total_bytes"));

  if (pg_server_version_num(test_url) >= 160000) {
    EXPECT_TRUE(s.contains("conflicting"));
  }
  if (pg_server_version_num(test_url) >= 170000) {
    EXPECT_TRUE(s.contains("invalidation_reason"));
    EXPECT_TRUE(s.contains("inactive_since"));
  }
  // The slot-synchronization skip is PostgreSQL 19. On a primary's own slot
  // nothing has skipped it, so the reason is null.
  if (pg_server_version_num(test_url) >= 190000) {
    ASSERT_TRUE(s.contains("slotsync_skip_reason")) << s.dump(2);
    EXPECT_TRUE(s["slotsync_skip_reason"].is_null()) << s.dump(2);
    EXPECT_TRUE(s.contains("slotsync_skip_count"));
    EXPECT_TRUE(s.contains("slotsync_last_skip"));
  } else {
    EXPECT_FALSE(s.contains("slotsync_skip_reason"));
    EXPECT_FALSE(s.contains("slotsync_skip_count"));
  }
}

// --- databaseStats enrichment ---

TEST_F(PostgresMCPServerTest, DatabaseStatsIncludesSessionCounters) {
  json r = srv->call_database_stats();
  ASSERT_TRUE(r.contains(test_dbname));
  auto& s = r[test_dbname];
  // These distinguish a database that is busy from one merely holding
  // transactions open; the commit/rollback counts cannot tell them apart.
  EXPECT_TRUE(s.contains("session_time"));
  EXPECT_TRUE(s.contains("active_time"));
  EXPECT_TRUE(s.contains("idle_in_transaction_time"));
  EXPECT_TRUE(s.contains("sessions"));
  EXPECT_TRUE(s.contains("sessions_abandoned"));
  EXPECT_TRUE(s.contains("sessions_fatal"));
  EXPECT_TRUE(s.contains("sessions_killed"));

  const bool pg18 = pg_server_version_num(test_url) >= 180000;
  EXPECT_EQ(s.contains("parallel_workers_to_launch"), pg18);
  EXPECT_EQ(s.contains("parallel_workers_launched"), pg18);
}

// --- listTableStats / tableStats version-gated columns ---

// Crash recovery discards the cumulative statistics and keeps the catalog, so
// a table vacuumed that morning comes back with rows in the millions, no live
// tuples and no vacuum on record: a neglected table, to anyone reading the
// fields the bloat review reads. Resetting one table's counters leaves exactly
// that picture without taking the server down.
TEST_F(PostgresMCPServerTest, TableStatsSayWhenTheCumulativeStatisticsAreNotThere) {
  // Each step from a connection of its own, which reports what it did when
  // it closes. A session that stays open holds its counts back for a while,
  // and the load's would then arrive after the reset and undo it. Behind a
  // pooler the backend stays open whatever the client does, so the reset also
  // waits until the load's inserts have been counted.
  auto run = [&](const std::string& sql) {
    pqxx::connection w(test_url);
    pqxx::nontransaction wn(w);
    wn.exec(sql);
  };
  run("DROP TABLE IF EXISTS grocery.lost_stats");
  run("CREATE TABLE grocery.lost_stats AS SELECT g AS id FROM generate_series(1, 5000) AS g");
  run("VACUUM ANALYZE grocery.lost_stats");

  // The statistics reach the view a moment after the command returns.
  auto settled = [&](bool want) {
    json r;
    for (int i = 0; i < 50; i++) {
      r = srv->call_table_stats("grocery", "lost_stats");
      if (r.value("cumulative_statistics_missing", json()) == want &&
          r["last_vacuum"].is_null() == want &&
          r["n_tup_ins"] == (want ? 0 : 5000))
        break;
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return r;
  };

  json before = settled(false);
  EXPECT_EQ(before["cumulative_statistics_missing"], false) << before.dump(2);
  EXPECT_FALSE(before.contains("note")) << before.dump(2);
  // Not a figure to hold it to: the vacuum sets it and the load's own count
  // is added whenever it arrives.
  EXPECT_GT(before["n_live_tup"].get<long long>(), 0) << before.dump(2);

  run("SELECT pg_stat_reset_single_table_counters('grocery.lost_stats'::regclass)");
  json after = settled(true);
  EXPECT_EQ(after["cumulative_statistics_missing"], true) << after.dump(2);
  // The catalog still counts the rows; only the counters are gone.
  EXPECT_EQ(after["rows"].get<double>(), 5000) << after.dump(2);
  EXPECT_EQ(after["n_live_tup"].get<long long>(), 0) << after.dump(2);
  ASSERT_TRUE(after.contains("note")) << after.dump(2);
  const std::string note = after["note"].get<std::string>();
  EXPECT_NE(note.find("not a table nobody maintains"), std::string::npos) << note;
  EXPECT_NE(note.find("counters_since"), std::string::npos) << note;
  EXPECT_EQ(note.find("standby"), std::string::npos) << note;

  // The schema-wide form carries the flag and not the sentence.
  json all = srv->call_list_table_stats("grocery", "lost_stats");
  ASSERT_TRUE(all.contains("lost_stats")) << all.dump(2);
  EXPECT_EQ(all["lost_stats"]["cumulative_statistics_missing"], true);
  EXPECT_FALSE(all["lost_stats"].contains("note"));

  // One more insert is enough to end it: the counters have seen the table.
  run("INSERT INTO grocery.lost_stats VALUES (5001)");
  json again;
  for (int i = 0; i < 50; i++) {
    again = srv->call_table_stats("grocery", "lost_stats");
    if (again["cumulative_statistics_missing"] == false) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  EXPECT_EQ(again["cumulative_statistics_missing"], false) << again.dump(2);

  // A partitioned parent has no live tuples by construction; that proves
  // nothing, so it is not asked.
  json parent = srv->call_table_stats("grocery", "events");
  ASSERT_TRUE(parent.contains("cumulative_statistics_missing")) << parent.dump(2);
  EXPECT_TRUE(parent["cumulative_statistics_missing"].is_null()) << parent.dump(2);

  run("DROP TABLE grocery.lost_stats");
}

TEST_F(PostgresMCPServerTest, TableStatsIncludeFailedHotUpdatesOnPg16AndLater) {
  const bool pg16 = pg_server_version_num(test_url) >= 160000;

  // The gate followed the fields out of the structure tools in 4.0.0.
  json listed = srv->call_list_table_stats("grocery");
  ASSERT_TRUE(listed.contains("users")) << listed.dump(2);
  // n_tup_newpage_upd counts updates that had to move the row to another
  // page: the direct measure of failed HOT updates.
  EXPECT_EQ(listed["users"].contains("n_tup_newpage_upd"), pg16);
  EXPECT_EQ(listed["users"].contains("last_seq_scan"), pg16);

  json one = srv->call_table_stats("grocery", "users");
  EXPECT_EQ(one.contains("n_tup_newpage_upd"), pg16);
  EXPECT_EQ(one.contains("last_seq_scan"), pg16);

  // What n_tup_newpage_upd is a share of. On every version: it was returned
  // alone through 4.6, and the prompt that reads it asks for the ratio.
  for (const char* f : {"n_tup_ins", "n_tup_upd", "n_tup_del", "n_tup_hot_upd"}) {
    ASSERT_TRUE(one.contains(f)) << f << ": " << one.dump(2).substr(0, 600);
    EXPECT_TRUE(one[f].is_number_integer()) << f;
    ASSERT_TRUE(listed["users"].contains(f)) << f;
    EXPECT_TRUE(listed["users"][f].is_number_integer()) << f;
  }

  // pg_stat_user_indexes.last_idx_scan is gated on the same release, and it is
  // built by concatenation now rather than erased out of a finished query --
  // the older approach failed silently if the literal ever drifted.
  ASSERT_FALSE(one["indexes"].empty()) << one.dump(2);
  for (auto& [name, idx] : one["indexes"].items()) {
    EXPECT_TRUE(idx.contains("index_uses")) << name;
    EXPECT_EQ(idx.contains("last_use"), pg16) << name;
  }
}

// --- 4.0.0 statistics split ---

TEST_F(PostgresMCPServerTest, TableStatsCarriesTheReadingsTableDetailsLost) {
  json r = srv->call_table_stats("grocery", "users");
  for (const char* f : {"table", "rows", "size_estimate", "estimated_from",
                        "seq_scan", "idx_scan", "n_live_tup", "n_dead_tup",
                        "n_mod_since_analyze", "n_ins_since_vacuum",
                        "last_vacuum", "last_analyze", "columns", "indexes"})
    EXPECT_TRUE(r.contains(f)) << f << " missing from tableStats";
  EXPECT_EQ(r["table"].get<std::string>(), "users");

  // The pg_stats histograms live here now, including the sample values.
  ASSERT_TRUE(r["columns"].contains("email")) << r["columns"].dump(2);
  for (const char* f : {"null_frac", "avg_width", "n_distinct",
                        "physical_order_correlation", "most_common_vals",
                        "most_common_freqs"})
    EXPECT_TRUE(r["columns"]["email"].contains(f)) << f;
}

TEST_F(PostgresMCPServerTest, TableStatsListsEveryColumnEvenWithoutStatistics) {
  // Nulls are kept rather than stripped: a column with no row in pg_stats has
  // never been analyzed, and that is the actionable signal. Stripping it would
  // make "never analyzed" and "column does not exist" look the same.
  json r = srv->call_table_stats("grocery", "users");
  json structure = srv->call_table("grocery", "users");
  EXPECT_EQ(r["columns"].size(), structure["columns"].size());
}

TEST_F(PostgresMCPServerTest, ListTableStatsCoversTheSchemaWithoutHistograms) {
  json r = srv->call_list_table_stats("grocery");
  ASSERT_TRUE(r.contains("users")) << r.dump(2);
  for (const char* f : {"rows", "size_estimate", "estimated_from", "seq_scan",
                        "idx_scan", "n_live_tup", "n_dead_tup", "last_vacuum",
                        "last_analyze"})
    EXPECT_TRUE(r["users"].contains(f)) << f << " missing from listTableStats";
  // Per-column histograms for every table in a schema is a payload nobody
  // asked for; name one table to tableStats instead.
  EXPECT_FALSE(r["users"].contains("columns"));
}

TEST_F(PostgresMCPServerTest, SizeEstimateIsNamedAsAnEstimateAndDatedByIt) {
  json stats = srv->call_table_stats("grocery", "users");
  // The field is deliberately not called `size`: relpages is only as fresh as
  // the last vacuum or analyze, and estimated_from is what lets a caller judge
  // that rather than guess.
  EXPECT_TRUE(stats.contains("size_estimate"));
  EXPECT_FALSE(stats.contains("size"));
  EXPECT_TRUE(stats.contains("estimated_from"));

  json measured = srv->call_table_size("grocery", "users");
  // ...and the measured tool uses the plain name, so the two can never be
  // confused for one another.
  EXPECT_TRUE(measured.contains("size"));
  EXPECT_FALSE(measured.contains("size_estimate"));

  // The estimate is relpages * BLCKSZ, and BLCKSZ is a compile-time option --
  // through 4.2.0 this multiplied by a literal 8192, which is only the default.
  // Asserting against the server's own block_size rather than against 8192 is
  // the point: on a cluster built with another page size the old arithmetic was
  // wrong by the ratio and nothing here would have noticed.
  pqxx::connection c(test_url);
  pqxx::nontransaction n(c);
  const long long blocksz = n.query_value<long long>("SELECT current_setting('block_size')::bigint");
  const long long relpages = n.query_value<long long>(
      "SELECT relpages::bigint FROM pg_class WHERE oid = 'grocery.users'::regclass");
  EXPECT_EQ(stats["size_estimate"].get<long long>(), relpages * blocksz);
}

TEST_F(PostgresMCPServerTest, TableSizeMeasuresEveryFork) {
  json r = srv->call_table_size("grocery", "users");
  for (const char* f : {"table", "kind", "main_size", "size", "indexes_size",
                        "total_size", "toast", "indexes"})
    EXPECT_TRUE(r.contains(f)) << f << " missing from tableSize";
  // pg_table_size covers the main fork plus the free space and visibility
  // maps, so it is at least the main fork; the grand total adds the indexes.
  EXPECT_GE(r["size"].get<long long>(), r["main_size"].get<long long>());
  EXPECT_GE(r["total_size"].get<long long>(), r["size"].get<long long>());
  ASSERT_FALSE(r["indexes"].empty());
  for (auto& [name, sz] : r["indexes"].items())
    EXPECT_TRUE(sz.is_number()) << name;
  // The TOAST sizes that left tableDetails landed here.
  ASSERT_FALSE(r["toast"].is_null());
  EXPECT_TRUE(r["toast"].contains("size"));
  EXPECT_TRUE(r["toast"].contains("index_size"));
}

TEST_F(PostgresMCPServerTest, ListTableSizesMeasuresEveryRelationInTheSchema) {
  json r = srv->call_list_table_sizes("grocery");
  ASSERT_TRUE(r.contains("users")) << r.dump(2);
  for (const char* f : {"kind", "size", "indexes_size", "total_size"})
    EXPECT_TRUE(r["users"].contains(f)) << f;
  EXPECT_GE(r["users"]["total_size"].get<long long>(),
            r["users"]["size"].get<long long>());
}

TEST_F(PostgresMCPServerTest, SizeToolsDoNotFailOnRelationsWithNoStorage) {
  // A view and a partitioned parent own no files. pg_table_size returns 0 for
  // them rather than raising, which is what lets listTableSizes cover a whole
  // schema without the caller pre-filtering by relkind -- but a caller reading
  // 0 off a partitioned table is being told about the parent, not the data,
  // and the tool description says so.
  json r = srv->call_list_table_sizes("grocery");
  bool saw_view = false;
  for (auto& [name, v] : r.items()) {
    if (v["kind"].get<std::string>() == "view") {
      saw_view = true;
      EXPECT_EQ(v["size"].get<long long>(), 0) << name;
    }
  }
  EXPECT_TRUE(saw_view) << "the fixture has no view to prove this with";
}

TEST_F(PostgresMCPServerTest, StatisticsSplitCorrectsTheSweepClassification) {
  // Reason 1, and the point of the whole exercise: structure is byte-identical
  // on a physical replica, so the structure tools must refuse a
  // replication_group sweep while the statistics tools accept one.
  json tools = srv->call_tools_list();
  std::map<std::string, json> by_name;
  for (const auto& t : tools) by_name[t.value("name", "")] = t;

  for (const char* n : {"listTables", "searchTables", "tableDetails",
                        "tableSize", "listTableSizes"}) {
    ASSERT_TRUE(by_name.count(n)) << n;
    EXPECT_FALSE(by_name[n]["inputSchema"]["properties"].contains("replication_group"))
        << n << " still advertises a replication-group sweep";
    EXPECT_NE(by_name[n].value("description", "").find("byte-identical here"),
              std::string::npos) << n;
  }
  for (const char* n : {"tableStats", "listTableStats"}) {
    ASSERT_TRUE(by_name.count(n)) << n;
    EXPECT_TRUE(by_name[n]["inputSchema"]["properties"].contains("replication_group"))
        << n << " cannot sweep, and it is the half that should";
    EXPECT_NE(by_name[n].value("description", "").find("each server's own"),
              std::string::npos) << n;
  }
}

TEST_F(PostgresMCPServerTest, TheGatedSizeToolsSayWhatTheyCost) {
  // The gate is the description, because MCP has no annotation for "expensive"
  // and a server cannot force a client to confirm. What it can do is make the
  // cost visible where the model chooses the tool.
  json tools = srv->call_tools_list();
  for (const auto& t : tools) {
    const std::string n = t.value("name", "");
    if (n != "tableSize" && n != "listTableSizes") continue;
    const std::string d = t.value("description", "");
    EXPECT_NE(d.find("AccessShareLock"), std::string::npos) << n;
    EXPECT_NE(d.find("AccessExclusiveLock"), std::string::npos) << n;
    EXPECT_NE(d.find("size_estimate"), std::string::npos)
        << n << " does not point at the free alternative";
  }
}

// --- progressStats ---

TEST_F(PostgresMCPServerTest, ProgressStatsReportsEveryCommandCategory) {
  json r = srv->call_progress_stats();
  // All six categories are always present, empty when nothing is running, so
  // a caller never has to guess whether a missing key means "idle" or
  // "unsupported on this version".
  for (const char* k : {"vacuum", "analyze", "create_index", "cluster", "copy", "basebackup"}) {
    ASSERT_TRUE(r.contains(k)) << r.dump(2);
    EXPECT_TRUE(r[k].is_array()) << k;
  }
}

TEST_F(PostgresMCPServerTest, ProgressStatsReportsARunningVacuum) {
  // Enough dead tuples, and a slow enough vacuum, that it is still running
  // when the tool is called.
  pqxx::connection setup(test_url);
  {
    pqxx::work w(setup);
    w.exec("CREATE TABLE grocery.vacuum_me AS "
           "SELECT g AS id, repeat('x', 200) AS pad FROM generate_series(1, 60000) g");
    w.exec("UPDATE grocery.vacuum_me SET pad = pad");
    w.commit();
  }

  // A separate connection, so the vacuum runs while this thread polls.
  pqxx::connection vac(test_url);
  {
    pqxx::nontransaction n(vac);
    n.exec("SET vacuum_cost_delay = 100");
    n.exec("SET vacuum_cost_limit = 10");
  }
  // pqxx has no async exec, so the vacuum is issued on a pipeline and the
  // tool is called while it is in flight.
  pqxx::nontransaction n(vac);
  pqxx::pipeline p(n);
  p.insert("VACUUM grocery.vacuum_me");

  json found, by_relation, by_pid, by_wrong_relation;
  for (int i = 0; i < 40 && found.is_null(); i++) {
    json r = srv->call_progress_stats();
    for (const auto& v : r["vacuum"]) {
      if (v.value("relation", "") == "grocery.vacuum_me") {
        found = v;
        // Exercise the filters while the command is genuinely in flight;
        // there is no other moment at which they can be observed working.
        by_relation = srv->call_progress_stats(0, "vacuum_me");
        by_pid = srv->call_progress_stats(v["pid"].get<int>(), "");
        by_wrong_relation = srv->call_progress_stats(0, "grocery.users");
      }
    }
  }

  // Cancel rather than wait: the vacuum was deliberately slowed to be
  // observable, so letting it run to completion would cost the suite a minute
  // for no extra coverage.
  if (!found.is_null()) {
    pqxx::connection killer(test_url);
    pqxx::nontransaction k(killer);
    k.exec("SELECT pg_cancel_backend(" + std::to_string(found["pid"].get<int>()) + ")");
  }
  try {
    p.complete();
  } catch (const pqxx::sql_error&) {
    // Expected: the cancellation above surfaces here.
  }

  pqxx::connection cleanup(test_url);
  pqxx::work drop(cleanup);
  drop.exec("DROP TABLE grocery.vacuum_me");
  drop.commit();

  if (found.is_null()) GTEST_SKIP() << "the vacuum finished before it could be observed";

  EXPECT_TRUE(found.contains("phase"));
  EXPECT_TRUE(found.contains("heap_blks_total"));
  EXPECT_TRUE(found.contains("scanned_percent"));
  EXPECT_TRUE(found.contains("elapsed_s"));
  EXPECT_EQ(found["query"].get<std::string>(), "VACUUM grocery.vacuum_me");
  // The PostgreSQL 17 rename is normalized behind a unit label rather than
  // pretended away: the old and new columns measure different things.
  if (pg_server_version_num(test_url) >= 170000) {
    EXPECT_EQ(found["dead_tuple_unit"].get<std::string>(), "bytes");
    EXPECT_TRUE(found.contains("max_dead_tuple_bytes"));
    EXPECT_TRUE(found.contains("num_dead_item_ids"));
    EXPECT_TRUE(found.contains("indexes_total"));
  }
  // delay_time is PostgreSQL 18, and the version gate is what is asserted here.
  // Not the magnitude: the poll above catches the vacuum on its first
  // iteration, which can be before it has slept at all, so a zero is a correct
  // reading of a vacuum that has not yet been throttled rather than a broken
  // field. Asserting a positive value would be asserting a race.
  if (pg_server_version_num(test_url) >= 180000) {
    ASSERT_TRUE(found.contains("delay_time_ms")) << found.dump(2);
    EXPECT_TRUE(found["delay_time_ms"].is_number()) << found.dump(2);
    EXPECT_GE(found["delay_time_ms"].get<double>(), 0.0);
    ASSERT_TRUE(found.contains("delay_percent"));
  } else {
    EXPECT_FALSE(found.contains("delay_time_ms"));
    EXPECT_FALSE(found.contains("delay_percent"));
  }
  // started_by is PostgreSQL 19, and this VACUUM was typed by a user.
  if (pg_server_version_num(test_url) >= 190000) {
    ASSERT_TRUE(found.contains("started_by")) << found.dump(2);
    EXPECT_EQ(found["started_by"].get<std::string>(), "manual");
  } else {
    EXPECT_FALSE(found.contains("started_by"));
  }
  if (pg_server_version_num(test_url) < 170000) {
    EXPECT_EQ(found["dead_tuple_unit"].get<std::string>(), "tuples");
    EXPECT_TRUE(found.contains("max_dead_tuples"));
    EXPECT_TRUE(found.contains("num_dead_tuples"));
  }

  // The bare relation name matches, and so does the pid.
  EXPECT_EQ(by_relation["vacuum"].size(), 1u) << by_relation.dump(2);
  EXPECT_EQ(by_pid["vacuum"].size(), 1u) << by_pid.dump(2);
  // A different table does not.
  EXPECT_TRUE(by_wrong_relation["vacuum"].empty()) << by_wrong_relation.dump(2);
  // A base backup has no relation, so a relation filter excludes that
  // category rather than matching everything in it.
  EXPECT_TRUE(by_relation["basebackup"].empty());
}

TEST_F(PostgresMCPServerTest, ProgressStatsUnknownRelationIsEmptyNotAnError) {
  // A regclass cast would raise "relation does not exist"; a diagnostic tool
  // should answer "nothing is running on that" instead.
  json r = srv->call_progress_stats(0, "no_such_table_anywhere");
  ASSERT_TRUE(r.contains("vacuum")) << r.dump(2);
  EXPECT_TRUE(r["vacuum"].empty());
  EXPECT_TRUE(r["create_index"].empty());
}

// --- ioStats ---

TEST_F(PostgresMCPServerTest, IoStatsReturnsRowsOrAVersionError) {
  json r = srv->call_io_stats();

  if (pg_server_version_num(test_url) < 160000) {
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("PostgreSQL 16"), std::string::npos);
    EXPECT_TRUE(r.contains("hint"));
    return;
  }

  ASSERT_TRUE(r.contains("io")) << r.dump(2);
  ASSERT_TRUE(r["io"].is_array());
  ASSERT_FALSE(r["io"].empty());
  auto& row = r["io"][0];
  EXPECT_TRUE(row.contains("backend_type"));
  EXPECT_TRUE(row.contains("object"));
  EXPECT_TRUE(row.contains("context"));
  EXPECT_TRUE(row.contains("reads"));
  EXPECT_TRUE(row.contains("writes"));
  EXPECT_TRUE(row.contains("hit_percent"));
  // The byte counters replaced op_bytes in PostgreSQL 18; before that there
  // is no honest way to report them.
  EXPECT_EQ(row.contains("read_bytes"), pg_server_version_num(test_url) >= 180000);
}

TEST_F(PostgresMCPServerTest, IoStatsFiltersByBackendTypeAndContext) {
  if (pg_server_version_num(test_url) < 160000)
    GTEST_SKIP() << "pg_stat_io requires PostgreSQL 16";

  json r = srv->call_io_stats(0, "checkpointer", "", "");
  ASSERT_TRUE(r.contains("io")) << r.dump(2);
  for (const auto& row : r["io"])
    EXPECT_EQ(row["backend_type"].get<std::string>(), "checkpointer");

  json c = srv->call_io_stats(0, "", "", "vacuum");
  for (const auto& row : c["io"])
    EXPECT_EQ(row["context"].get<std::string>(), "vacuum");
}

TEST_F(PostgresMCPServerTest, IoStatsPerBackendNeedsPg18AndSaysSo) {
  if (pg_server_version_num(test_url) < 160000)
    GTEST_SKIP() << "pg_stat_io requires PostgreSQL 16";

  // A live backend of our own, so the pid certainly exists.
  pqxx::connection victim(test_url);
  pqxx::work t(victim);
  int pid = t.exec("SELECT pg_backend_pid()")[0][0].as<int>();

  json r = srv->call_io_stats(pid, "", "", "");

  if (pg_server_version_num(test_url) < 180000) {
    // pg_stat_io has no pid column at all; the per-backend function is 18+.
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("PostgreSQL 18"), std::string::npos);
    EXPECT_TRUE(r.contains("hint"));
  } else {
    EXPECT_EQ(r["pid"].get<int>(), pid);
    ASSERT_TRUE(r.contains("io")) << r.dump(2);
    // WAL is a separate function: a backend can be quiet in I/O and still be
    // writing WAL heavily, so it is reported alongside rather than inferred.
    ASSERT_TRUE(r.contains("wal")) << r.dump(2);
    EXPECT_TRUE(r["wal"].contains("wal_records"));
    EXPECT_TRUE(r["wal"].contains("wal_bytes"));
    for (const auto& row : r["io"])
      EXPECT_EQ(row["backend_type"].get<std::string>(), "client backend");
  }
  t.abort();
}

// --- wraparoundStatus ---

namespace {

// The 'tables' array keyed by name, for the assertions below.
const json* find_table(const json& tables, const std::string& name) {
  for (const auto& t : tables)
    if (t.value("name", "") == name) return &t;
  return nullptr;
}

}  // namespace

TEST_F(PostgresMCPServerTest, WraparoundStatusReportsLimitsAndDatabases) {
  json r = srv->call_wraparound_status("", 20);
  ASSERT_TRUE(r.contains("limits")) << r.dump(2);
  EXPECT_TRUE(r["limits"].contains("autovacuum_freeze_max_age"));
  EXPECT_TRUE(r["limits"].contains("autovacuum_multixact_freeze_max_age"));
  EXPECT_TRUE(r["limits"].contains("vacuum_failsafe_age"));
  // The two thresholds PostgreSQL itself uses, spelled out as varsup.c derives
  // them rather than as bare constants -- through 4.2.0 this asserted
  // 2146483647, a 1,000,000 delta PostgreSQL has not used for many releases,
  // which reported two million transactions of headroom that did not exist.
  constexpr long long kWrap = 2147483647LL;         // MaxTransactionId >> 1
  EXPECT_EQ(r["limits"]["wraparound_limit"].get<long long>(),
            kWrap - 3000000LL);                     // xidStopLimit
  EXPECT_EQ(r["limits"]["wraparound_warn_limit"].get<long long>(),
            kWrap - 40000000LL);                    // xidWarnLimit
  // The warning fires first, so its budget is always the smaller of the two.
  EXPECT_LT(r["limits"]["wraparound_warn_limit"].get<long long>(),
            r["limits"]["wraparound_limit"].get<long long>());

  ASSERT_TRUE(r.contains("databases"));
  ASSERT_TRUE(r["databases"].contains(test_dbname));
  auto& db = r["databases"][test_dbname];
  EXPECT_GE(db["xid_age"].get<long long>(), 0);
  EXPECT_GE(db["mxid_age"].get<long long>(), 0);
  EXPECT_LT(db["xid_percent_of_wraparound_limit"].get<double>(), 100.0);
  EXPECT_GT(db["xids_until_wraparound_limit"].get<long long>(), 0);
  // Both budgets are reported, and the warning one is always reached first.
  EXPECT_GT(db["xids_until_warn_limit"].get<long long>(), 0);
  EXPECT_LT(db["xids_until_warn_limit"].get<long long>(),
            db["xids_until_wraparound_limit"].get<long long>());
  // Multixacts have the same two thresholds, and both documents claimed both
  // axes carried them while only the xid half did.
  EXPECT_LT(db["mxid_percent_of_wraparound_limit"].get<double>(), 100.0);
  EXPECT_GT(db["mxids_until_wraparound_limit"].get<long long>(), 0);
  EXPECT_LT(db["mxids_until_warn_limit"].get<long long>(),
            db["mxids_until_wraparound_limit"].get<long long>());
}

TEST_F(PostgresMCPServerTest, WraparoundStatusReportsPerTableFreezeOverride) {
  json r = srv->call_wraparound_status("grocery", 50);
  ASSERT_TRUE(r.contains("tables"));
  ASSERT_TRUE(r["tables"].is_array());

  const json* zoo = find_table(r["tables"], "index_zoo");
  ASSERT_NE(zoo, nullptr) << r["tables"].dump(2);
  // The fixture sets autovacuum_freeze_max_age on this table, so the effective
  // limit must come from reloptions rather than the server-wide setting.
  EXPECT_EQ((*zoo)["freeze_max_age"].get<long long>(), 100000000LL);
  EXPECT_EQ((*zoo)["freeze_max_age_source"].get<std::string>(), "reloptions");

  const json* users = find_table(r["tables"], "users");
  ASSERT_NE(users, nullptr);
  EXPECT_EQ((*users)["freeze_max_age_source"].get<std::string>(), "server");
  EXPECT_EQ((*users)["kind"].get<std::string>(), "table");
  EXPECT_TRUE((*users)["toast_for"].is_null());

  // relallfrozen and the cumulative vacuum timings are PostgreSQL 18+. They
  // turn an age into an estimate of the work left: an old relfrozenxid on a
  // table that is already fully frozen is a different problem entirely.
  const bool pg18 = pg_server_version_num(test_url) >= 180000;
  EXPECT_EQ(users->contains("frozen_percent"), pg18);
  EXPECT_EQ(users->contains("relallfrozen"), pg18);
  EXPECT_EQ(users->contains("total_autovacuum_time_ms"), pg18);
}

TEST_F(PostgresMCPServerTest, WraparoundStatusIncludesToastTables) {
  // A TOAST table carries its own relfrozenxid and is invisible in
  // pg_stat_user_tables, yet is frequently the relation holding the horizon
  // back; leaving it out would understate the risk.
  json r = srv->call_wraparound_status("", 5000);
  bool found_toast = false;
  for (const auto& t : r["tables"]) {
    if (t.value("kind", "") == "toast table") {
      found_toast = true;
      EXPECT_FALSE(t["toast_for"].is_null());
      break;
    }
  }
  EXPECT_TRUE(found_toast);
}

TEST_F(PostgresMCPServerTest, WraparoundStatusHonoursLimit) {
  json r = srv->call_wraparound_status("", 3);
  EXPECT_LE(r["tables"].size(), 3u);
}

// --- duplicateIndexes ---

namespace {

// Names of every index in an 'identical' group that contains `name`.
std::vector<std::string> identical_group_of(const json& r, const std::string& name) {
  for (const auto& g : r["identical"]) {
    std::vector<std::string> names;
    for (const auto& i : g["indexes"]) names.push_back(i["name"].get<std::string>());
    if (std::find(names.begin(), names.end(), name) != names.end()) return names;
  }
  return {};
}

bool is_reported_redundant(const json& r, const std::string& name) {
  for (const auto& e : r["redundant"])
    if (e["index"].get<std::string>() == name) return true;
  return false;
}

}  // namespace

TEST_F(PostgresMCPServerTest, DuplicateIndexesGroupsExactDuplicates) {
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  ASSERT_TRUE(r.contains("identical")) << r.dump(2);

  auto group = identical_group_of(r, "zoo_a");
  ASSERT_EQ(group.size(), 2u) << r["identical"].dump(2);
  EXPECT_NE(std::find(group.begin(), group.end(), "zoo_a_again"), group.end());
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesGroupsIdenticalExpressionIndexes) {
  // Expression columns have attnum 0 in indkey, so a detector comparing indkey
  // alone would call any two expression indexes duplicates. These two really
  // are duplicates, and the next test proves two different ones are not.
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  auto group = identical_group_of(r, "zoo_lower_c");
  ASSERT_EQ(group.size(), 2u) << r["identical"].dump(2);
  EXPECT_NE(std::find(group.begin(), group.end(), "zoo_lower_c2"), group.end());
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesReportsPrefixRedundancy) {
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  ASSERT_TRUE(r.contains("redundant")) << r.dump(2);

  bool found = false;
  for (const auto& e : r["redundant"]) {
    if (e["index"].get<std::string>() == "zoo_a") {
      found = true;
      EXPECT_EQ(e["covered_by"].get<std::string>(), "zoo_a_b");
      EXPECT_NE(e["reason"].get<std::string>().find("leading prefix"), std::string::npos);
      EXPECT_TRUE(e.contains("size"));
      EXPECT_TRUE(e.contains("idx_scan"));
      EXPECT_TRUE(e["valid"].get<bool>());
      break;
    }
  }
  EXPECT_TRUE(found) << r["redundant"].dump(2);
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesSkipsDifferentSortOrder) {
  // (a DESC) cannot serve a query that wants (a, b) in ascending order, so it
  // is not covered by zoo_a_b however much the column list suggests otherwise.
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  EXPECT_FALSE(is_reported_redundant(r, "zoo_a_desc")) << r["redundant"].dump(2);
  EXPECT_TRUE(identical_group_of(r, "zoo_a_desc").empty());
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesSkipsPartialIndex) {
  // A partial index covers a different row set entirely.
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  EXPECT_FALSE(is_reported_redundant(r, "zoo_a_part")) << r["redundant"].dump(2);
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesNeverCallsAUniqueIndexRedundant) {
  // zoo_c_uq is a prefix of zoo_c_d_uq, but dropping it would drop the
  // uniqueness constraint on c, which the wider index does not enforce.
  json r = srv->call_duplicate_indexes("grocery", "index_zoo");
  EXPECT_FALSE(is_reported_redundant(r, "zoo_c_uq")) << r["redundant"].dump(2);
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesFindsNothingOnACleanTable) {
  json r = srv->call_duplicate_indexes("grocery", "users");
  EXPECT_TRUE(r["identical"].empty()) << r["identical"].dump(2);
  EXPECT_TRUE(r["redundant"].empty()) << r["redundant"].dump(2);
}

TEST_F(PostgresMCPServerTest, DuplicateIndexesWholeSchemaFindsTheZooTable) {
  json r = srv->call_duplicate_indexes("grocery", "");
  bool found = false;
  for (const auto& g : r["identical"])
    if (g["table"].get<std::string>() == "grocery.index_zoo") found = true;
  EXPECT_TRUE(found) << r["identical"].dump(2);
}

// --- checkpointStats ---

TEST_F(PostgresMCPServerTest, CheckpointStatsNormalizesAcrossServerVersions) {
  json r = srv->call_checkpoint_stats();
  ASSERT_TRUE(r.contains("source")) << r.dump(2);

  // Whichever view supplied them, the caller sees the same field names.
  ASSERT_TRUE(r.contains("checkpointer"));
  auto& c = r["checkpointer"];
  EXPECT_TRUE(c.contains("checkpoints_timed"));
  EXPECT_TRUE(c.contains("checkpoints_requested"));
  EXPECT_TRUE(c.contains("checkpoints_total"));
  EXPECT_TRUE(c.contains("timed_percent"));
  EXPECT_TRUE(c.contains("write_time_ms"));
  EXPECT_TRUE(c.contains("sync_time_ms"));
  EXPECT_TRUE(c.contains("buffers_written"));

  ASSERT_TRUE(r.contains("bgwriter"));
  EXPECT_TRUE(r["bgwriter"].contains("buffers_clean"));
  EXPECT_TRUE(r["bgwriter"].contains("buffers_alloc"));

  ASSERT_TRUE(r.contains("wal"));
  EXPECT_TRUE(r["wal"].contains("wal_records"));
  EXPECT_TRUE(r["wal"].contains("wal_bytes"));
  EXPECT_TRUE(r["wal"].contains("wal_buffers_full"));

  ASSERT_TRUE(r.contains("settings"));
  EXPECT_TRUE(r["settings"].contains("checkpoint_timeout"));
  EXPECT_TRUE(r["settings"].contains("max_wal_size"));
  EXPECT_TRUE(r["settings"].contains("checkpoint_completion_target"));
}

TEST_F(PostgresMCPServerTest, CheckpointStatsReportsBackendWritesWhereverTheyLive) {
  json r = srv->call_checkpoint_stats();
  // Before 17 they are columns of pg_stat_bgwriter; from 17 they moved to
  // pg_stat_io. Either way the count has to be reachable.
  if (pg_server_version_num(test_url) >= 170000) {
    ASSERT_TRUE(r.contains("backend_io")) << r.dump(2);
    ASSERT_TRUE(r["backend_io"].contains("client backend")) << r["backend_io"].dump(2);
    EXPECT_TRUE(r["backend_io"]["client backend"].contains("writes"));
  } else {
    EXPECT_TRUE(r["bgwriter"].contains("buffers_backend")) << r["bgwriter"].dump(2);
    EXPECT_TRUE(r["bgwriter"].contains("buffers_backend_fsync"));
  }
}

// --- tableIOStats ---

TEST_F(PostgresMCPServerTest, TableIOStatsReportsPerObjectHitRatios) {
  json r = srv->call_table_io_stats("grocery", "", 50);
  ASSERT_TRUE(r.contains("grocery.users")) << r.dump(2);
  auto& u = r["grocery.users"];
  EXPECT_TRUE(u.contains("heap_blks_read"));
  EXPECT_TRUE(u.contains("heap_blks_hit"));
  EXPECT_TRUE(u.contains("heap_hit_percent"));
  EXPECT_TRUE(u.contains("idx_blks_read"));
  EXPECT_TRUE(u.contains("idx_hit_percent"));
  EXPECT_TRUE(u.contains("total_hit_percent"));
  EXPECT_TRUE(u.contains("size"));
  // No per-index breakdown for a whole-schema sweep.
  EXPECT_TRUE(u["indexes"].is_null());
}

TEST_F(PostgresMCPServerTest, TableIOStatsAddsPerIndexBreakdownForANamedTable) {
  json r = srv->call_table_io_stats("grocery", "users", 20);
  ASSERT_EQ(r.size(), 1u);
  ASSERT_TRUE(r.contains("grocery.users"));
  auto& idx = r["grocery.users"]["indexes"];
  ASSERT_TRUE(idx.is_object()) << r.dump(2);
  ASSERT_TRUE(idx.contains("users_pkey")) << idx.dump(2);
  EXPECT_TRUE(idx["users_pkey"].contains("idx_blks_read"));
  EXPECT_TRUE(idx["users_pkey"].contains("idx_hit_percent"));
  EXPECT_TRUE(idx["users_pkey"].contains("idx_scan"));
  EXPECT_TRUE(idx["users_pkey"].contains("size"));
}

TEST_F(PostgresMCPServerTest, TableIOStatsRatioIsNullNotZeroWithoutTraffic) {
  // An untouched table has read 0 and hit 0. Reporting 0% would read as "every
  // access missed the cache", which is the opposite of what happened.
  pqxx::connection c(test_url);
  pqxx::work t(c);
  t.exec("CREATE TABLE grocery.never_read (id INT)");
  t.commit();

  json r = srv->call_table_io_stats("grocery", "never_read", 20);
  ASSERT_TRUE(r.contains("grocery.never_read")) << r.dump(2);
  EXPECT_TRUE(r["grocery.never_read"]["heap_hit_percent"].is_null());

  pqxx::work drop(c);
  drop.exec("DROP TABLE grocery.never_read");
  drop.commit();
}

// --- hostCapacity ---

// pg_settings reports the value for THIS session, so an ALTER ROLE ... SET is
// invisible to a DBA connected as anyone else -- and through 4.2.0 the
// committed worst case was computed from the global work_mem alone, so a role
// configured with a larger one made the figure understated, in the direction
// that reads as safe. The override has to move the worst case, not merely
// appear beside it.
// 4.2.1 returned one overrides row per role. On a multi-tenant cluster that is
// one row per tenant: measured on a real 723-role database it was 701 rows,
// 698 of them the same search_path, 105 kB -- past the client's payload limit,
// so the tool returned nothing and took capacity-check and
// triage-active-sessions with it. The three overrides that mattered were in
// the other three rows.
//
// Collapsing by (scope, name, value) loses nothing that answers the question:
// two roles with DIFFERENT values stay separate, which is the whole point of
// reading this at all.
TEST_F(PostgresMCPServerTest, IdenticalOverridesCollapseAndDistinctOnesDoNot) {
  const std::string pre = "licht_ov_" + std::to_string(getpid()) + "_";
  const int kRoles = 12;
  {
    pqxx::nontransaction n(*admin_conn);
    for (int i = 0; i < kRoles; i++) {
      const std::string r = pre + std::to_string(i);
      n.exec("DROP ROLE IF EXISTS \"" + r + "\"");
      n.exec("CREATE ROLE \"" + r + "\"");
      // Every tenant gets the same search_path: the repetition this fixes.
      // Unquoted list form. Quoting the whole string would store it as a
      // single schema NAMED "tenant, public", which is not what any real
      // configuration means and stores a quoted value.
      n.exec("ALTER ROLE \"" + r + "\" SET search_path = tenant, public");
    }
    // ...and one that differs, which must survive as its own row.
    n.exec("ALTER ROLE \"" + pre + "0\" SET statement_timeout = '10s'");
  }

  json r = srv->call_host_capacity(0, 0, "");
  ASSERT_TRUE(r.contains("overrides")) << r.dump(2);

  int search_path_groups = 0, timeout_groups = 0;
  for (const auto& o : r["overrides"]) {
    if (o["name"] == "search_path" && o["value"].get<std::string>().find("tenant") == 0) {
      search_path_groups++;
      // One row for all twelve, carrying the count rather than the names.
      EXPECT_GE(o["count"].get<int>(), kRoles) << o.dump(2);
      EXPECT_LE(o["roles"].size(), 5u) << o.dump(2);
      EXPECT_TRUE(o["names_truncated"].get<bool>()) << o.dump(2);
    }
    if (o["name"] == "statement_timeout" && o["value"] == "10s") {
      timeout_groups++;
      // A distinct value is not collapsed into the crowd.
      EXPECT_EQ(o["count"].get<int>(), 1) << o.dump(2);
      EXPECT_EQ(o["roles"].size(), 1u) << o.dump(2);
      EXPECT_EQ(o["roles"][0].get<std::string>(), pre + "0");
      EXPECT_FALSE(o["names_truncated"].get<bool>());
    }
  }
  EXPECT_EQ(search_path_groups, 1) << "identical overrides must collapse to one row: "
                                   << r["overrides"].dump(2);
  EXPECT_EQ(timeout_groups, 1) << "a distinct override must survive collapsing";

  // The payload has to stay small, which is the entire point.
  EXPECT_LT(r["overrides"].dump().size(), 4096u) << r["overrides"].dump(2);

  {
    pqxx::nontransaction n(*admin_conn);
    for (int i = 0; i < kRoles; i++)
      n.exec("DROP ROLE IF EXISTS \"" + pre + std::to_string(i) + "\"");
  }
}

TEST_F(PostgresMCPServerTest, HostCapacityCountsPerRoleOverridesInTheWorstCase) {
  const std::string role = "licht_hc_" + std::to_string(getpid());
  json before = srv->call_host_capacity(0, 0, "");
  ASSERT_TRUE(before.contains("overrides")) << before.dump(2);
  const long long base_worst =
      before["derived"]["committed_worst_case_bytes"].get<long long>();
  EXPECT_FALSE(before["derived"]["work_mem_is_overridden"].get<bool>());

  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\"");
    // Far above any plausible global default, so the GREATEST cannot be a
    // coincidence of the fixture's settings.
    n.exec("ALTER ROLE \"" + role + "\" SET work_mem = '512MB'");
  }

  json after = srv->call_host_capacity(0, 0, "");
  bool found = false;
  for (const auto& o : after["overrides"])
    if (o["name"].get<std::string>() == "work_mem"
        && std::find(o["roles"].begin(), o["roles"].end(), json(role)) != o["roles"].end()) {
      found = true;
      EXPECT_EQ(o["scope"].get<std::string>(), "role");
      EXPECT_EQ(o["value"].get<std::string>(), "512MB");
      // A value nothing else shares is its own group, never folded into a count.
      EXPECT_EQ(o["count"].get<int>(), 1) << o.dump(2);
    }
  EXPECT_TRUE(found) << after["overrides"].dump(2);

  EXPECT_TRUE(after["derived"]["work_mem_is_overridden"].get<bool>());
  EXPECT_EQ(after["derived"]["work_mem_effective_max_bytes"].get<long long>(),
            512LL * 1024 * 1024);
  // The point of the whole fix: the worst case moved.
  EXPECT_GT(after["derived"]["committed_worst_case_bytes"].get<long long>(), base_worst);

  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

TEST_F(PostgresMCPServerTest, HostCapacitySaysSoWhenNoHardwareWasInjected) {
  json r = srv->call_host_capacity(0, 0, "");
  ASSERT_TRUE(r.contains("host")) << r.dump(2);
  EXPECT_FALSE(r["host"]["configured"].get<bool>());
  ASSERT_TRUE(r.contains("hint"));
  EXPECT_NE(r["hint"].get<std::string>().find("PG_LICHT_HOST_RAM_MB"), std::string::npos);

  // The settings are still readable; only the ratios that need RAM are null.
  ASSERT_TRUE(r["settings"].contains("shared_buffers"));
  EXPECT_TRUE(r["derived"]["shared_buffers_percent_of_ram"].is_null());
  // ... and the ones that don't need it are still computed.
  EXPECT_FALSE(r["derived"]["work_mem_times_max_connections_bytes"].is_null());
}

TEST_F(PostgresMCPServerTest, HostCapacityComputesRatiosFromInjectedHardware) {
  json r = srv->call_host_capacity(4096, 8, "local nvme");
  ASSERT_TRUE(r["host"]["configured"].get<bool>()) << r.dump(2);
  EXPECT_EQ(r["host"]["ram_mb"].get<long long>(), 4096);
  EXPECT_EQ(r["host"]["ram_bytes"].get<long long>(), 4096LL * 1048576);
  EXPECT_EQ(r["host"]["vcpus"].get<int>(), 8);
  EXPECT_EQ(r["host"]["storage"].get<std::string>(), "local nvme");
  EXPECT_EQ(r["host"]["source"].get<std::string>(), "argument");
  EXPECT_FALSE(r.contains("hint"));

  auto& d = r["derived"];
  EXPECT_FALSE(d["shared_buffers_percent_of_ram"].is_null());
  EXPECT_GT(d["shared_buffers_percent_of_ram"].get<double>(), 0.0);
  EXPECT_FALSE(d["max_parallel_workers_per_vcpu"].is_null());
  EXPECT_FALSE(d["committed_worst_case_percent_of_ram"].is_null());
}

// Memory the operating system holds outside the page cache -- a ZFS ARC of a
// fixed size. Through 4.6 the worst case had no place for it, and on a 32 GB
// server with an 8 GB ARC read 82% where the truth was over 100%.
TEST_F(PostgresMCPServerTest, HostCapacityCountsReservedMemoryInTheWorstCase) {
  json without = srv->call_host_capacity(32768, 16, "");
  json with = srv->call_host_capacity(32768, 16, "", 8192);
  const json& a = without["derived"];
  const json& b = with["derived"];
  // Not declared is null, never a zero that reads as "nothing is reserved".
  ASSERT_TRUE(a.contains("host_reserved_bytes")) << a.dump(2);
  EXPECT_TRUE(a["host_reserved_bytes"].is_null()) << a.dump(2);
  EXPECT_FALSE(without["host"].contains("reserved_mb"));

  const long long reserved = 8192LL * 1048576LL;
  EXPECT_EQ(b["host_reserved_bytes"].get<long long>(), reserved);
  EXPECT_NEAR(b["host_reserved_percent_of_ram"].get<double>(), 25.0, 0.05);
  EXPECT_EQ(with["host"]["reserved_mb"], 8192);
  EXPECT_EQ(b["committed_worst_case_bytes"].get<long long>(),
            a["committed_worst_case_bytes"].get<long long>() + reserved);
  EXPECT_NEAR(b["committed_worst_case_percent_of_ram"].get<double>(),
              a["committed_worst_case_percent_of_ram"].get<double>() + 25.0, 0.11);

}

// A hash table is allowed work_mem x hash_mem_multiplier, and the worst case
// counts one work_mem per connection. The allowance is reported beside it and
// not folded in, so the worst case means what it meant.
TEST_F(PostgresMCPServerTest, HostCapacityReportsWhatAHashMayTake) {
  json r = srv->call_host_capacity(32768, 16, "");
  const json& s = r["settings"];
  const json& d = r["derived"];
  ASSERT_TRUE(s.contains("hash_mem_multiplier")) << s.dump(2);
  // A multiplier has no unit, so no byte count: null, not zero.
  EXPECT_TRUE(s["hash_mem_multiplier"]["bytes"].is_null());
  const double mult = std::stod(s["hash_mem_multiplier"]["setting"].get<std::string>());
  const long long work_mem = d["work_mem_effective_max_bytes"].get<long long>();
  const long long processes =
    std::stoll(s["max_parallel_workers_per_gather"]["setting"].get<std::string>()) + 1;

  const long long one = d["work_mem_times_hash_mem_multiplier_bytes"].get<long long>();
  EXPECT_EQ(one, std::llround(static_cast<double>(work_mem) * mult)) << d.dump(2);
  EXPECT_EQ(d["one_hash_node_all_processes_bytes"].get<long long>(),
            std::llround(static_cast<double>(work_mem) * mult
                         * static_cast<double>(processes))) << d.dump(2);
  EXPECT_NEAR(d["one_hash_node_all_processes_percent_of_ram"].get<double>(),
              100.0 * static_cast<double>(work_mem) * mult * static_cast<double>(processes)
                / (32768.0 * 1048576.0), 0.06);
  // Beside the worst case, not inside it.
  const long long worst =
    s["shared_buffers"]["bytes"].get<long long>()
    + work_mem * std::stoll(s["max_connections"]["setting"].get<std::string>())
    + s["maintenance_work_mem"]["bytes"].get<long long>()
      * std::stoll(s["autovacuum_max_workers"]["setting"].get<std::string>());
  EXPECT_EQ(d["committed_worst_case_bytes"].get<long long>(), worst) << d.dump(2);

  // Without host RAM the bytes are still there and the percentage is null.
  json bare = srv->call_host_capacity(0, 0, "");
  EXPECT_EQ(bare["derived"]["one_hash_node_all_processes_bytes"].get<long long>(),
            d["one_hash_node_all_processes_bytes"].get<long long>());
  EXPECT_TRUE(bare["derived"]["one_hash_node_all_processes_percent_of_ram"].is_null());
}

TEST_F(PostgresMCPServerTest, HostCapacityResolvesByteUnitsPerSetting) {
  json r = srv->call_host_capacity(0, 0, "");
  auto& s = r["settings"];
  // shared_buffers is counted in 8kB pages, work_mem in kB; both must come
  // back as bytes so a caller never has to know which.
  ASSERT_TRUE(s["shared_buffers"]["bytes"].is_number());
  EXPECT_EQ(s["shared_buffers"]["bytes"].get<long long>(),
            s["shared_buffers"]["setting"].get<std::string>().empty()
              ? 0 : std::stoll(s["shared_buffers"]["setting"].get<std::string>()) * 8192);
  ASSERT_TRUE(s["work_mem"]["bytes"].is_number());
  EXPECT_EQ(s["work_mem"]["bytes"].get<long long>(),
            std::stoll(s["work_mem"]["setting"].get<std::string>()) * 1024);
  // max_connections has no unit, so it has no byte count -- null, not zero.
  EXPECT_TRUE(s["max_connections"]["bytes"].is_null());
  // A "-1" setting means "derived from another GUC", not a negative size.
  if (s.contains("autovacuum_work_mem") &&
      s["autovacuum_work_mem"]["setting"].get<std::string>() == "-1") {
    EXPECT_TRUE(s["autovacuum_work_mem"]["bytes"].is_null());
  }
}

// --- explainQuery ---

TEST_F(PostgresMCPServerTest, ExplainQueryReturnsAPlan) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users", json::array(), false, 0);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["generic"].get<bool>());
  EXPECT_FALSE(r["analyzed"].get<bool>());
  EXPECT_TRUE(r["read_only"].get<bool>());
  EXPECT_EQ(r["source"].get<std::string>(), "sql");
  ASSERT_TRUE(r["plan"].is_array());
  EXPECT_TRUE(r["plan"][0].contains("Plan"));
}

TEST_F(PostgresMCPServerTest, ExplainQueryAnalyzeAddsActualTimings) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users", json::array(), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_TRUE(r["analyzed"].get<bool>());
  EXPECT_TRUE(r["plan"][0].contains("Execution Time"));
  EXPECT_TRUE(r["plan"][0]["Plan"].contains("Actual Total Time"));
}

TEST_F(PostgresMCPServerTest, ExplainQueryAnalyzeRequiresExplicitTimeout) {
  EXPECT_THROW(srv->call_explain_query("", "SELECT 1", json::array(), true, 0),
               std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQueryPlaceholdersFallBackToGenericPlan) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                   json::array(), false, 0);
  if (pg_server_version_num(test_url) >= 160000) {
    ASSERT_TRUE(r.contains("plan")) << r.dump(2);
    EXPECT_TRUE(r["generic"].get<bool>());
    EXPECT_FALSE(r["analyzed"].get<bool>());
  } else {
    // GENERIC_PLAN is PG16+; older servers return an actionable hint instead.
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_TRUE(r.contains("hint"));
  }
}

TEST_F(PostgresMCPServerTest, ExplainQueryGenericPlanIsNeverAnalyzed) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                   json::array(), true, 5000);
  if (pg_server_version_num(test_url) >= 160000) {
    EXPECT_TRUE(r["generic"].get<bool>());
    EXPECT_FALSE(r["analyzed"].get<bool>());
    ASSERT_TRUE(r.contains("note"));
  } else {
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_TRUE(r.contains("hint"));
  }
}

TEST_F(PostgresMCPServerTest, ExplainQueryWithParamsGivesRealPlanAndAnalyzes) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                   json::array({1}), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["generic"].get<bool>());
  EXPECT_TRUE(r["analyzed"].get<bool>());
  EXPECT_TRUE(r["plan"][0].contains("Execution Time"));
}

// The write gate: a plan is inspected for ModifyTable before anything runs.
TEST_F(PostgresMCPServerTest, ExplainQueryRefusesToAnalyzeUpdate) {
  json r = srv->call_explain_query(
    "", "UPDATE grocery.users SET name = 'zzz' WHERE id = 1", json::array(), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["read_only"].get<bool>());
  EXPECT_FALSE(r["analyzed"].get<bool>());
  ASSERT_TRUE(r.contains("note"));
  json chk = srv->call_check_key("grocery", "users", json::array({1}));
  EXPECT_TRUE(chk["exists"].get<bool>());
}

// The case a root-node-only check would miss: the ModifyTable is nested under
// a CTE subplan.
TEST_F(PostgresMCPServerTest, ExplainQueryRefusesToAnalyzeDataModifyingCTE) {
  json r = srv->call_explain_query(
    "", "WITH d AS (DELETE FROM grocery.users WHERE id = 2 RETURNING *) SELECT * FROM d",
    json::array(), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["read_only"].get<bool>());
  EXPECT_FALSE(r["analyzed"].get<bool>());
  json chk = srv->call_check_key("grocery", "users", json::array({2}));
  EXPECT_TRUE(chk["exists"].get<bool>());
}

TEST_F(PostgresMCPServerTest, ExplainQueryRejectsUtilityStatements) {
  EXPECT_THROW(srv->call_explain_query("", "SET work_mem = '4MB'", json::array(), false, 0),
               std::exception);
  EXPECT_THROW(srv->call_explain_query("", "VACUUM grocery.users", json::array(), false, 0),
               std::exception);
  EXPECT_THROW(srv->call_explain_query("", "CREATE TABLE t(i int)", json::array(), false, 0),
               std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQueryRejectsMultipleStatements) {
  EXPECT_THROW(srv->call_explain_query("", "SELECT 1; SELECT 2", json::array(), false, 0),
               std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQueryAcceptsATrailingSemicolon) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users;", json::array(), false, 0);
  EXPECT_TRUE(r.contains("plan")) << r.dump(2);
}

TEST_F(PostgresMCPServerTest, ExplainQueryRejectsBothOrNeitherSource) {
  EXPECT_THROW(srv->call_explain_query("", "", json::array(), false, 0), std::exception);
  EXPECT_THROW(srv->call_explain_query("123", "SELECT 1", json::array(), false, 0),
               std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQuerySyntaxErrorReturnsHint) {
  json r = srv->call_explain_query("", "SELECT FROM WHERE", json::array(), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_TRUE(r.contains("hint"));
}

// Values reach EXECUTE as SQL text, so escaping is the only thing standing
// between a parameter and statement injection.
TEST_F(PostgresMCPServerTest, ExplainQueryParamsAreNotInjectable) {
  json r = srv->call_explain_query(
    "", "SELECT * FROM grocery.users WHERE name = $1",
    json::array({"x'); DROP TABLE grocery.users; --"}), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_TRUE(r["analyzed"].get<bool>());
  json chk = srv->call_check_key("grocery", "users", json::array({1}));
  EXPECT_TRUE(chk["exists"].get<bool>());
}

TEST_F(PostgresMCPServerTest, ExplainQueryNullParamBindsAsSqlNull) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE name = $1",
                                   json::array({nullptr}), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_TRUE(r["analyzed"].get<bool>());
}

TEST_F(PostgresMCPServerTest, ExplainQueryWrongParamCountThrows) {
  EXPECT_THROW(srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                       json::array({1, 2}), false, 0), std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQueryTimeoutIsClamped) {
  json r = srv->call_explain_query("", "SELECT 1", json::array(), true, 999999);
  EXPECT_EQ(r["timeout_ms"].get<int>(), 30000);
  json r2 = srv->call_explain_query("", "SELECT 1", json::array(), false, 0);
  EXPECT_EQ(r2["timeout_ms"].get<int>(), 5000);
}

TEST_F(PostgresMCPServerTest, ExplainQueryTimeoutFiresOnSlowAnalyze) {
  json r = srv->call_explain_query("", "SELECT pg_sleep(5)", json::array(), true, 200);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("timeout"), std::string::npos);
  EXPECT_TRUE(r.contains("hint"));
}

// Prepared statements are session state and survive ROLLBACK, so a leak would
// accumulate on a reused connection. Two identical calls must both succeed.
TEST_F(PostgresMCPServerTest, ExplainQueryLeavesNoPreparedStatementBehind) {
  for (int i = 0; i < 3; i++) {
    json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                     json::array({1}), true, 5000);
    ASSERT_TRUE(r["analyzed"].get<bool>()) << r.dump(2);
  }
}

// --- what an analyzed explain must not do (4.7.2) ---

// A READ ONLY transaction does not stop a function whose effect is not a
// write to a table. Through 4.7.1 this statement ran, and with
// pg_terminate_backend in its place it ended another session. The lock is the
// stand-in here because another connection can see whether it was taken.
TEST_F(PostgresMCPServerTest, ExplainQueryRefusesToAnalyzeAVolatileFunction) {
  json r = srv->call_explain_query("", "SELECT pg_advisory_lock(424242)", json::array(), true, 2000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  ASSERT_TRUE(r.contains("volatile_functions")) << r.dump(2);
  EXPECT_EQ(r["volatile_functions"], json::array({"pg_catalog.pg_advisory_lock"}));
  EXPECT_NE(r["note"].get<std::string>().find("VOLATILE"), std::string::npos);
  {
    pqxx::nontransaction n(*admin_conn);
    EXPECT_EQ(n.exec("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' "
                     "AND objid = 424242")[0][0].as<int>(), 0);
  }
  // Through a set-returning call, which the plan names without parentheses,
  // and through a prepared statement.
  json scan = srv->call_explain_query("", "SELECT * FROM pg_notify('licht', 'x')",
                                      json::array(), true, 2000);
  EXPECT_FALSE(scan["analyzed"].get<bool>()) << scan.dump(2);
  json prep = srv->call_explain_query("", "SELECT pg_advisory_lock($1)",
                                      json::array({424242}), true, 2000);
  EXPECT_FALSE(prep["analyzed"].get<bool>()) << prep.dump(2);

  // Volatile and harmless: a different value each time, or a wait.
  json ok = srv->call_explain_query(
      "", "SELECT random(), clock_timestamp(), pg_sleep(0) FROM grocery.users",
      json::array(), true, 2000);
  EXPECT_TRUE(ok["analyzed"].get<bool>()) << ok.dump(2);
  EXPECT_FALSE(ok.contains("volatile_functions"));
  // Volatile because the state they read moves, not because they move it.
  json reads = srv->call_explain_query(
      "", "SELECT count(*), max(pg_total_relation_size('grocery.users'::regclass)) FROM pg_locks",
      json::array(), true, 2000);
  EXPECT_TRUE(reads["analyzed"].get<bool>()) << reads.dump(2);
  // Reading a file is another matter.
  json file = srv->call_explain_query("", "SELECT pg_ls_dir('.')", json::array(), true, 2000);
  EXPECT_FALSE(file["analyzed"].get<bool>()) << file.dump(2);
  // A name inside a string constant is not a call.
  json quoted = srv->call_explain_query(
      "", "SELECT 'pg_terminate_backend(1)'::text FROM grocery.users",
      json::array(), true, 2000);
  EXPECT_TRUE(quoted["analyzed"].get<bool>()) << quoted.dump(2);
  // Without analyze nothing is executed, and nothing is refused.
  json plain = srv->call_explain_query("", "SELECT pg_advisory_lock(424242)", json::array(), false, 0);
  EXPECT_TRUE(plain.contains("plan")) << plain.dump(2);
  EXPECT_FALSE(plain.contains("volatile_functions"));
}

// PostgreSQL's message for a failed cast quotes the value that failed, and
// through 4.7.1 it was returned as `detail`: one row's value per call, handed
// on to whoever operates the agent.
TEST_F(PostgresMCPServerTest, ExplainQueryErrorDoesNotQuoteAValue) {
  const std::string secret = "licht-secret-9131";
  json r = srv->call_explain_query(
      "", "SELECT v::int FROM (VALUES ('" + secret + "'), ('x')) AS t(v) WHERE random() >= 0",
      json::array(), true, 2000);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r.dump().find(secret), std::string::npos) << r.dump(2);
  EXPECT_FALSE(r.contains("detail"));
  EXPECT_EQ(r["sqlstate"].get<std::string>(), "22P02");
  EXPECT_EQ(r["condition"].get<std::string>(), "invalid_text_representation");
  // A value cast to regclass fails with a name error, which is about the
  // statement only when it is raised before the statement runs.
  json reg = srv->call_explain_query(
      "", "SELECT v::regclass FROM (VALUES ('" + secret + "'), ('x')) AS t(v) WHERE random() >= 0",
      json::array(), true, 2000);
  ASSERT_TRUE(reg.contains("error")) << reg.dump(2);
  EXPECT_EQ(reg.dump().find(secret), std::string::npos) << reg.dump(2);
  // An error about the statement as written still carries the message: it
  // quotes only what the caller sent.
  json typo = srv->call_explain_query("", "SELECT no_such_column FROM grocery.users",
                                      json::array(), false, 0);
  ASSERT_TRUE(typo.contains("detail")) << typo.dump(2);
  EXPECT_NE(typo["detail"].get<std::string>().find("no_such_column"), std::string::npos);
}

// Neither a prepared statement nor a session advisory lock is undone by
// ROLLBACK, and the connection outlives the call: this server keeps it for
// the next one, and behind a pooler in transaction mode it goes back to the
// pool. With the cleanup removed this fails both directly and pooled.
TEST_F(PostgresMCPServerTest, ExplainQueryLeavesNothingBehindWhenItFails) {
  json r = srv->call_explain_query("", "SELECT pg_sleep($1)", json::array({5}), true, 200);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("timeout"), std::string::npos);
  EXPECT_THROW(srv->call_explain_query("", "SELECT $1::int", json::array({1, 2}), false, 0),
               std::exception);
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    EXPECT_EQ(n.exec("SELECT count(*) FROM pg_prepared_statements "
                     "WHERE name LIKE 'pg_licht_explain_%'")[0][0].as<int>(), 0);
  }
  // A lock taken by a function that is not declared volatile: the gate cannot
  // see it, so the lock has to be released afterwards.
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("CREATE OR REPLACE FUNCTION grocery.licht_sneaky_lock() RETURNS int STABLE "
           "LANGUAGE plpgsql AS 'BEGIN PERFORM pg_advisory_lock(424243); RETURN 1; END'");
  }
  json sneaky = srv->call_explain_query(
      "", "SELECT grocery.licht_sneaky_lock() FROM grocery.users LIMIT 1", json::array(), true, 2000);
  EXPECT_TRUE(sneaky.value("analyzed", false)) << sneaky.dump(2);
  {
    pqxx::nontransaction n(*admin_conn);
    int held = 1;
    for (int i = 0; i < 20 && held > 0; i++) {
      held = n.exec("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' "
                    "AND objid = 424243")[0][0].as<int>();
      if (held > 0) n.exec("SELECT pg_sleep(0.05)");
    }
    EXPECT_EQ(held, 0);
  }
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP FUNCTION IF EXISTS grocery.licht_sneaky_lock()");
  }
}

// The gate reads what a function declares, and only the operator knows what
// the functions of their own database do. budgets.ini carries both
// corrections: a function declared STABLE that is not to run, and one that is
// volatile only because nobody labelled it.
TEST_F(PostgresMCPServerTest, BudgetsForbidAndAllowFunctionsByName) {
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("CREATE OR REPLACE FUNCTION grocery.licht_reader(int) RETURNS int "
           "LANGUAGE plpgsql AS 'BEGIN RETURN $1 + 1; END'");
    n.exec("CREATE OR REPLACE FUNCTION grocery.licht_declared_stable(int) RETURNS int STABLE "
           "LANGUAGE plpgsql AS 'BEGIN RETURN $1 + 1; END'");
  }
  const std::string reader = "SELECT grocery.licht_reader(id) FROM grocery.users";
  const std::string stable = "SELECT grocery.licht_declared_stable(id) FROM grocery.users";
  PostgresMCPServer s(test_url);

  // Built-in: unlabelled is volatile and refused, with the two ways out named.
  json r = s.call_explain_query("", reader, json::array(), true, 2000);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_EQ(r["volatile_functions"], json::array({"grocery.licht_reader"}));
  EXPECT_NE(r["note"].get<std::string>().find("allowed_functions"), std::string::npos);
  EXPECT_NE(r["note"].get<std::string>().find("STABLE"), std::string::npos);
  r = s.call_explain_query("", stable, json::array(), true, 2000);
  EXPECT_TRUE(r["analyzed"].get<bool>()) << r.dump(2);

  s.set_budgets(pglicht::Budgets::parse_text(
      "[analyze]\n"
      "allowed_functions = grocery.licht_reader\n"
      "forbidden_functions = grocery.licht_declared_stable, pg_catalog.pg_sleep\n", "t"));
  r = s.call_explain_query("", reader, json::array(), true, 2000);
  EXPECT_TRUE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_FALSE(r.contains("volatile_functions"));
  r = s.call_explain_query("", stable, json::array(), true, 2000);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_EQ(r["forbidden_functions"], json::array({"grocery.licht_declared_stable"}));
  EXPECT_NE(r["note"].get<std::string>().find("forbidden_functions"), std::string::npos);
  // A function the built-in list lets through can be forbidden too.
  r = s.call_explain_query("", "SELECT pg_sleep(0)", json::array(), true, 2000);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_EQ(r["forbidden_functions"], json::array({"pg_catalog.pg_sleep"}));
  // Without analyze nothing is executed, so nothing is refused.
  r = s.call_explain_query("", stable, json::array(), false, 0);
  EXPECT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r.contains("forbidden_functions"));

  // In both lists, forbidden wins.
  s.set_budgets(pglicht::Budgets::parse_text(
      "[analyze]\nallowed_functions = grocery.licht_reader\n"
      "forbidden_functions = grocery.licht_reader\n", "t"));
  r = s.call_explain_query("", reader, json::array(), true, 2000);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);
  EXPECT_TRUE(r.contains("forbidden_functions")) << r.dump(2);
  // Allowing a name in one schema does not allow it in another.
  s.set_budgets(pglicht::Budgets::parse_text(
      "[analyze]\nallowed_functions = public.licht_reader\n", "t"));
  r = s.call_explain_query("", reader, json::array(), true, 2000);
  EXPECT_FALSE(r["analyzed"].get<bool>()) << r.dump(2);

  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP FUNCTION IF EXISTS grocery.licht_reader(int)");
    n.exec("DROP FUNCTION IF EXISTS grocery.licht_declared_stable(int)");
  }
}

TEST(BudgetsFunctionListTest, NamesAreSchemaAndNameAndNothingElse) {
  const auto b = pglicht::Budgets::parse_text(
      "[analyze]\nforbidden_functions = audit.log_event , public.wrap, audit.log_event\n"
      "allowed_functions =\n", "t");
  ASSERT_EQ(b.analyze_forbidden.size(), 2u);
  EXPECT_EQ(b.analyze_forbidden[0], std::make_pair(std::string("audit"), std::string("log_event")));
  EXPECT_EQ(b.analyze_forbidden[1], std::make_pair(std::string("public"), std::string("wrap")));
  EXPECT_TRUE(b.analyze_allowed.empty());
  EXPECT_TRUE(pglicht::Budgets{}.analyze_forbidden.empty());
  for (const char* bad : {"log_event", "audit.log_event(int)", "a.b.c", ".x", "x.",
                          "\"Audit\".log", "audit.log event", "audit.a,,audit.b"}) {
    const std::string text = std::string("[analyze]\nforbidden_functions = ") + bad + "\n";
    EXPECT_THROW(pglicht::Budgets::parse_text(text, "t"), std::runtime_error) << bad;
    const std::string allowed = std::string("[analyze]\nallowed_functions = ") + bad + "\n";
    EXPECT_THROW(pglicht::Budgets::parse_text(allowed, "t"), std::runtime_error) << bad;
  }
  // The refusal says what the entry should have been.
  try {
    pglicht::Budgets::parse_text("[analyze]\nforbidden_functions = log_event\n", "t");
    ADD_FAILURE() << "a name without a schema was accepted";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("schema.name"), std::string::npos) << e.what();
  }
  // The keys belong to [analyze] alone.
  EXPECT_THROW(pglicht::Budgets::parse_text("[payload]\nforbidden_functions = a.b\n", "t"),
               std::runtime_error);
}

// EXPLAIN checks privileges as the statement would, analyze or not, so a role
// that may read everything still cannot have an UPDATE explained.
TEST_F(PostgresMCPServerTest, ExplainOfAWriteWithoutThePrivilegeSaysWhy) {
  const std::string role = "licht_ex_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\" LOGIN");
    n.exec("GRANT pg_monitor, pg_read_all_data TO \"" + role + "\"");
  }
  const std::string url = std::regex_replace(
      test_url, std::regex(R"(\buser\s*=\s*\S+)"), "") + " user=" + role;
  bool usable = false;
  try {
    pqxx::connection probe(url);
    pqxx::work t(probe);
    usable = (t.exec("SELECT current_user")[0][0].as<std::string>() == role);
  } catch (const std::exception&) {
  }
  if (usable) {
    PostgresMCPServer limited{url};
    json r = limited.call_explain_query("", "UPDATE grocery.users SET id = id WHERE id = 1",
                                        json::array(), false, 0);
    EXPECT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r.value("error", std::string()).find("privilege"), std::string::npos) << r.dump(2);
    EXPECT_NE(r.value("hint", std::string()).find("pg_read_all_data"), std::string::npos);
    json sel = limited.call_explain_query("", "SELECT * FROM grocery.users", json::array(), false, 0);
    EXPECT_TRUE(sel.contains("plan")) << sel.dump(2);
  }
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
  if (!usable) GTEST_SKIP() << "cannot log in as a second role here (peer auth or a forced pool user)";
}

// --- the limits on a request, before it is parsed (4.7.2) ---

TEST(RequestLimitsTest, DepthIsCountedOutsideStrings) {
  const auto nested = [](size_t n) { return std::string(n, '[') + std::string(n, ']'); };
  EXPECT_TRUE(PostgresMCPServer::request_refusal(nested(128)).empty());
  EXPECT_NE(PostgresMCPServer::request_refusal(nested(129)).find("nested"), std::string::npos);
  EXPECT_NE(PostgresMCPServer::request_refusal(std::string(200000, '[')).find("128"),
            std::string::npos);
  // Mixed, and never closed.
  std::string mixed;
  for (int i = 0; i < 100; i++) mixed += "{\"a\":[";
  EXPECT_FALSE(PostgresMCPServer::request_refusal(mixed).empty());
  // A statement's text may hold as many brackets as it likes, escaped quotes
  // and all.
  const std::string in_string =
      R"({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"explainQuery",)"
      R"("arguments":{"sql":"SELECT '\"' || ')" + std::string(5000, '[') + R"('"}}})";
  EXPECT_TRUE(PostgresMCPServer::request_refusal(in_string).empty());
  // Siblings are not depth.
  std::string wide = "[";
  for (int i = 0; i < 1000; i++) wide += "[],";
  wide += "[]]";
  EXPECT_TRUE(PostgresMCPServer::request_refusal(wide).empty());
  EXPECT_TRUE(PostgresMCPServer::request_refusal("not json at all").empty());
}

TEST(RequestLimitsTest, ALongLineIsDroppedAndTheNextOneIsStillRead) {
  const size_t cap = PostgresMCPServer::kMaxRequestBytes;
  std::istringstream in(std::string(cap + 4096, 'a') + "\n{\"id\":1}\n\nlast");
  std::string line;
  ASSERT_TRUE(PostgresMCPServer::read_request_line(in, line));
  EXPECT_EQ(line.size(), cap + 1);
  EXPECT_NE(PostgresMCPServer::request_refusal(line).find("16 MiB"), std::string::npos);
  ASSERT_TRUE(PostgresMCPServer::read_request_line(in, line));
  EXPECT_EQ(line, "{\"id\":1}");
  ASSERT_TRUE(PostgresMCPServer::read_request_line(in, line));
  EXPECT_EQ(line, "");
  ASSERT_TRUE(PostgresMCPServer::read_request_line(in, line));
  EXPECT_EQ(line, "last");
  EXPECT_FALSE(PostgresMCPServer::read_request_line(in, line));
  // Exactly at the limit is a request like any other.
  std::istringstream at(std::string(cap, 'a') + "\n");
  ASSERT_TRUE(PostgresMCPServer::read_request_line(at, line));
  EXPECT_TRUE(PostgresMCPServer::request_refusal(line).empty());
}

// Through 4.7.1 the first of these lines ended the process with a
// segmentation fault. It is answered, and so is the request after it.
TEST_F(PostgresMCPServerTest, ADeeplyNestedRequestIsRefusedAndTheServerGoesOn) {
  PostgresMCPServer own(test_url);
  std::istringstream in(
      R"({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"x":)" +
      std::string(200000, '[') + std::string(200000, ']') + "}}\n" +
      R"({"jsonrpc":"2.0","id":7,"method":"tools/list"})" + "\n");
  std::ostringstream out, err;
  std::streambuf* const saved_in = std::cin.rdbuf(in.rdbuf());
  std::streambuf* const saved_out = std::cout.rdbuf(out.rdbuf());
  std::streambuf* const saved_err = std::cerr.rdbuf(err.rdbuf());
  own.run();
  std::cin.rdbuf(saved_in);
  std::cout.rdbuf(saved_out);
  std::cerr.rdbuf(saved_err);
  std::cin.clear();

  std::istringstream lines(out.str());
  std::string first, second;
  ASSERT_TRUE(std::getline(lines, first));
  ASSERT_TRUE(std::getline(lines, second));
  const json refused = json::parse(first);
  EXPECT_EQ(refused["error"]["code"].get<int>(), -32600);
  EXPECT_TRUE(refused["id"].is_null());
  EXPECT_NE(refused["error"]["message"].get<std::string>().find("nested deeper than 128"),
            std::string::npos);
  const json listed = json::parse(second);
  EXPECT_EQ(listed["id"].get<int>(), 7);
  EXPECT_TRUE(listed["result"].contains("tools"));
}

TEST_F(PostgresMCPServerTest, ExplainQueryRejectsNonNumericQueryId) {
  EXPECT_THROW(srv->call_explain_query("abc", "", json::array(), false, 0), std::exception);
  EXPECT_THROW(srv->call_explain_query("1; DROP TABLE x", "", json::array(), false, 0),
               std::exception);
}

TEST_F(PostgresMCPServerTest, ExplainQueryByQueryIdReportsMissingExtension) {
  // pg_stat_statements is per-database and the test database is created fresh,
  // so the extension is absent here -- the same reason
  // StatementStatsReturnsHintWhenNotInstalled passes.
  json r = srv->call_explain_query("123456789", "", json::array(), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_TRUE(r.contains("hint"));
  // Preloaded or not depends on the server (the rig preloads it); either way
  // the extension is not created here, and the message says which case it is.
  EXPECT_EQ(r.value("extension_created", json()), false) << r.dump(2);
  EXPECT_EQ(r["error"].get<std::string>(),
            r.value("library_loaded", json()) == json(true)
              ? "pg_stat_statements is preloaded but not created in this database"
              : "pg_stat_statements is not installed");
}

// --- explainQuery against a real pg_stat_statements ---
//
// The main fixture's database deliberately has no pg_stat_statements (which is
// what StatementStatsReturnsHintWhenNotInstalled asserts), so the queryid path
// gets its own database and creates the extension there. It skips when the
// library is not preloaded, so this still passes on a server without it.
//
// This exists because both bugs found in the queryid path were null fields
// coming back from pg_stat_statements, which no amount of sql-argument testing
// would have caught.
class PgssMCPServerTest : public ::testing::Test {
protected:
  static pqxx::connection* admin;
  static PostgresMCPServer* srv;
  static std::string dbname;
  static std::string url;
  static bool available;

  static void SetUpTestSuite() {
    const char* env_url = std::getenv("DATABASE_URL");
    std::string base = env_url;
    dbname = "pg_licht_pgss_" + std::to_string(getpid());

    try {
      admin = new pqxx::connection(base);
      {
        pqxx::nontransaction n(*admin);
        n.exec("CREATE DATABASE \"" + dbname + "\"");
      }

      std::regex dbname_re(R"(\bdbname\s*=\s*\S+)");
      if (std::regex_search(base, dbname_re))
        url = std::regex_replace(base, dbname_re, "dbname=" + dbname);
      else
        url = base + " dbname=" + dbname;

      pqxx::connection c(url);
      {
        // In a schema of its own, off the default search_path, for the same
        // reason as pgstattuple in the main fixture: statementStats and
        // explainQuery's queryid path have to find the view by catalog
        // lookup, not by hoping it is in public.
        pqxx::work t(c);
        t.exec("CREATE SCHEMA extensions");
        t.exec("CREATE EXTENSION pg_stat_statements SCHEMA extensions");
        t.commit();
      }
      {
        // CREATE EXTENSION succeeds even when the library is not in
        // shared_preload_libraries (e.g. the stock postgres Docker image), but
        // *reading* the view then fails at runtime with "must be loaded via
        // shared_preload_libraries". Probe the view itself so the suite skips
        // in that case instead of failing every test body.
        pqxx::work t(c);
        t.exec("SELECT 1 FROM extensions.pg_stat_statements LIMIT 1");
        t.commit();
      }
      {
        // Generate a statement with a placeholder so the recovered text is
        // normalised, which is the case the tool has to cope with.
        pqxx::work t(c);
        t.exec("SELECT count(*) FROM pg_class WHERE relname LIKE 'pg_%'");
        t.commit();
      }
      srv = new PostgresMCPServer(url);
      available = true;
    } catch (const std::exception&) {
      // Most likely pg_stat_statements is not in shared_preload_libraries.
      available = false;
    }
  }

  static void TearDownTestSuite() {
    delete srv; srv = nullptr;
    if (admin) {
      try {
        pqxx::nontransaction n(*admin);
        n.exec("DROP DATABASE IF EXISTS \"" + dbname + "\" WITH (FORCE)");
      } catch (const std::exception&) {}
      delete admin; admin = nullptr;
    }
  }

  void SetUp() override {
    if (!available)
      GTEST_SKIP() << "pg_stat_statements unavailable (not in shared_preload_libraries)";
  }

  // The queryid of the seeded statement, as a decimal string.
  static std::string seeded_queryid() {
    pqxx::connection c(url);
    pqxx::work t(c);
    pqxx::result r = t.exec(
      "SELECT queryid::text FROM extensions.pg_stat_statements "
      "WHERE query ILIKE 'SELECT count(*) FROM pg_class%' "
      "AND dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) "
      "ORDER BY total_exec_time DESC LIMIT 1");
    return r.empty() ? std::string{} : r[0][0].as<std::string>();
  }
};

pqxx::connection* PgssMCPServerTest::admin = nullptr;
PostgresMCPServer* PgssMCPServerTest::srv = nullptr;
std::string PgssMCPServerTest::dbname;
std::string PgssMCPServerTest::url;
bool PgssMCPServerTest::available = false;

// The plan is built in THIS server's session, not in the one the statement
// runs in, and work_mem alone can change the algorithm rather than the cost.
// SETTINGS is what names the environment that produced the plan; without it
// there is nothing for a reader to compare against hostCapacity.overrides and
// nothing to notice.
TEST_F(PostgresMCPServerTest, ExplainNamesTheSettingsThePlanWasBuiltUnder) {
  json r = srv->call_explain_query("", "SELECT count(*) FROM grocery.users", json::array(),
                                   false, 0);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  ASSERT_TRUE(r["plan"].is_array() && !r["plan"].empty()) << r["plan"].dump(2);
  // EXPLAIN (SETTINGS) emits the block only when something differs from the
  // built-in default. This server always sets one such thing itself -- the
  // per-transaction statement_timeout -- but that is not a planner GUC and
  // need not appear, so the assertion is on the option being accepted and the
  // plan surviving it rather than on a particular key being present.
  EXPECT_TRUE(r["plan"][0].contains("Plan")) << r["plan"][0].dump(2);
}

// The same option has to survive every path that produces a plan, including
// the prepared one -- a caller comparing a generic plan against an analyzed
// one needs both halves labelled with the environment that built them.
TEST_F(PostgresMCPServerTest, ExplainKeepsSettingsOnThePreparedPath) {
  json r = srv->call_explain_query("", "SELECT * FROM grocery.users WHERE id = $1",
                                   json::array({1}), false, 0);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["generic"].get<bool>()) << r.dump(2);
  ASSERT_TRUE(r["plan"].is_array() && !r["plan"].empty());
  EXPECT_TRUE(r["plan"][0].contains("Plan"));
}

TEST_F(PgssMCPServerTest, RecoversStatementByQueryIdAndPlansItGenerically) {
  std::string qid = seeded_queryid();
  ASSERT_FALSE(qid.empty());

  json r = srv->call_explain_query(qid, "", json::array(), false, 0);
  if (pg_server_version_num(url) >= 160000) {
    ASSERT_TRUE(r.contains("plan")) << r.dump(2);
    EXPECT_EQ(r["source"].get<std::string>(), "pg_stat_statements");
    // The recovered text is normalised, so it can only be planned generically.
    EXPECT_TRUE(r["generic"].get<bool>());
    EXPECT_NE(r["sql"].get<std::string>().find("$1"), std::string::npos);
  } else {
    // GENERIC_PLAN is PG16+; the normalized statement can't be planned without
    // params, but the recovered stats still come back.
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_TRUE(r.contains("hint"));
  }
  ASSERT_TRUE(r.contains("statement"));
  EXPECT_GT(r["statement"]["calls"].get<long long>(), 0);
}

TEST_F(PgssMCPServerTest, ParamsTurnARecoveredStatementIntoARealAnalyzedPlan) {
  std::string qid = seeded_queryid();
  ASSERT_FALSE(qid.empty());

  json r = srv->call_explain_query(qid, "", json::array({"pg_%"}), true, 5000);
  ASSERT_TRUE(r.contains("plan")) << r.dump(2);
  EXPECT_FALSE(r["generic"].get<bool>());
  EXPECT_TRUE(r["analyzed"].get<bool>());
  EXPECT_TRUE(r["plan"][0].contains("Execution Time"));
}

TEST_F(PgssMCPServerTest, StatementStatsCarriesEvictionInfoAlongsideTheRows) {
  json r = srv->call_statement_stats(5);
  ASSERT_TRUE(r.is_object()) << r.dump(2);
  ASSERT_TRUE(r.contains("statements"));
  ASSERT_TRUE(r["statements"].is_array());
  ASSERT_FALSE(r["statements"].empty());

  // dealloc is what says whether this list is "the slowest queries" or only
  // "the slowest of those not yet evicted" -- a distinction that cannot be
  // drawn from the rows themselves.
  ASSERT_TRUE(r.contains("info")) << r.dump(2);
  EXPECT_TRUE(r["info"].contains("dealloc"));
  EXPECT_TRUE(r["info"].contains("stats_reset"));
  EXPECT_TRUE(r.contains("max"));
}

TEST_F(PgssMCPServerTest, StatementStatsRanksByTheRequestedColumn) {
  json by_calls = srv->call_statement_stats(50, "", "calls", 0);
  ASSERT_TRUE(by_calls.contains("statements")) << by_calls.dump(2);
  EXPECT_EQ(by_calls["order_by"].get<std::string>(), "calls");

  long long prev = -1;
  for (const auto& s : by_calls["statements"]) {
    long long c = s["calls"].get<long long>();
    if (prev >= 0) { EXPECT_LE(c, prev) << by_calls.dump(2); }
    prev = c;
  }

  // Ranking by total time buries a statement called twice at 40s under one
  // called ten million times at 2ms; mean_exec_time is the other question,
  // and it must produce a genuinely different ordering key.
  json by_mean = srv->call_statement_stats(50, "", "mean_exec_time", 0);
  EXPECT_EQ(by_mean["order_by"].get<std::string>(), "mean_exec_time");
  double prev_mean = -1;
  for (const auto& s : by_mean["statements"]) {
    double m = s["mean_exec_ms"].get<double>();
    if (prev_mean >= 0) { EXPECT_LE(m, prev_mean + 1e-9); }
    prev_mean = m;
  }
}

TEST_F(PgssMCPServerTest, StatementStatsRejectsAnUnknownOrderByColumn) {
  // The sort column cannot be a bind parameter, so it is resolved through a
  // fixed table. Anything else must be refused rather than reach the SQL.
  try {
    srv->call_statement_stats(5, "", "1; DROP TABLE x", 0);
    FAIL() << "expected an unknown order_by to be rejected";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("unknown order_by"), std::string::npos);
    EXPECT_NE(msg.find("mean_exec_time"), std::string::npos) << msg;
  }
}

TEST_F(PgssMCPServerTest, StatementStatsFiltersByQueryIdAndReturnsFullText) {
  json all = srv->call_statement_stats(200, "", "", 0);
  ASSERT_FALSE(all["statements"].empty());
  std::string qid = all["statements"][0]["query_id"].get<std::string>();

  // Comparing row counts is not the property under test, and it breaks as soon
  // as both fetches hit the limit: what filtering has to do is narrow the
  // result to one queryid, however many (user, database) rows carry it --
  // pg_stat_statements keeps one entry per pair, so one queryid can
  // legitimately match several.
  std::set<std::string> all_ids;
  for (const auto& s : all["statements"]) all_ids.insert(s["query_id"].get<std::string>());
  ASSERT_GT(all_ids.size(), 1u) << "nothing to narrow from";

  json one = srv->call_statement_stats(200, qid, "", 0);
  ASSERT_FALSE(one["statements"].empty()) << one.dump(2);
  std::set<std::string> one_ids;
  for (const auto& s : one["statements"]) one_ids.insert(s["query_id"].get<std::string>());
  EXPECT_EQ(one_ids.size(), 1u) << one.dump(2);
  EXPECT_EQ(*one_ids.begin(), qid);
  EXPECT_LE(one["statements"].size(), all["statements"].size());
}

TEST_F(PgssMCPServerTest, StatementStatsMinCallsExcludesOneOffStatements) {
  json r = srv->call_statement_stats(50, "", "mean_exec_time", 1000000000LL);
  // Nothing in a fresh test database has been called a billion times.
  EXPECT_TRUE(r["statements"].empty()) << r.dump(2);
}

TEST_F(PgssMCPServerTest, StatementStatsQueryIdIsTextAndFeedsExplainQuery) {
  json r = srv->call_statement_stats(5);
  ASSERT_FALSE(r["statements"].empty());
  const json& first = r["statements"][0];

  // A queryid is 64-bit. Emitted as a JSON number it would be rounded by any
  // client that parses numbers as doubles, and the round-tripped value would
  // then not be found by explainQuery.
  ASSERT_TRUE(first["query_id"].is_string()) << first.dump(2);
  std::string qid = first["query_id"].get<std::string>();

  json e = srv->call_explain_query(qid, "", json::array(), false, 0);
  // Whatever the outcome, it must not be "no entry for that queryid": the id
  // came straight out of the same view a moment ago.
  if (e.contains("error")) {
    EXPECT_EQ(e["error"].get<std::string>().find("no pg_stat_statements entry"),
              std::string::npos) << e.dump(2);
  }
}

TEST_F(PgssMCPServerTest, UnknownQueryIdReturnsHint) {
  json r = srv->call_explain_query("987654321987654321", "", json::array(), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("no pg_stat_statements entry"),
            std::string::npos);
  EXPECT_TRUE(r.contains("hint"));
}

// pg_stat_statements keeps entries for databases that have since been dropped,
// so the LEFT JOIN to pg_database yields a null name. Reading that with
// json::value() throws; this is the regression test for that.
TEST_F(PgssMCPServerTest, QueryIdFromADroppedDatabaseIsReportedNotCrashed) {
  std::string victim = dbname + "_victim";
  {
    pqxx::nontransaction n(*admin);
    n.exec("CREATE DATABASE \"" + victim + "\"");
  }
  std::string victim_url = std::regex_replace(
    url, std::regex(R"(\bdbname\s*=\s*\S+)"), "dbname=" + victim);
  {
    pqxx::connection c(victim_url);
    pqxx::work t(c);
    // The marker must be an identifier, not a literal: pg_stat_statements
    // normalises literals away, so a distinctive string constant would not
    // survive to be searched for.
    t.exec("SELECT count(*) AS zzz_victim_marker FROM pg_class");
    t.commit();
  }
  std::string qid;
  {
    pqxx::connection c(url);
    pqxx::work t(c);
    pqxx::result r = t.exec(
      "SELECT queryid::text FROM extensions.pg_stat_statements "
      "WHERE query ILIKE '%zzz_victim_marker%' ORDER BY total_exec_time DESC LIMIT 1");
    if (!r.empty()) qid = r[0][0].as<std::string>();
  }
  {
    pqxx::nontransaction n(*admin);
    n.exec("DROP DATABASE \"" + victim + "\" WITH (FORCE)");
  }
  if (qid.empty()) GTEST_SKIP() << "could not seed a foreign-database statement";

  json r = srv->call_explain_query(qid, "", json::array(), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("no longer exists"), std::string::npos);
  EXPECT_TRUE(r.contains("hint"));
}

// pg_stat_statements tracks utility statements, and after a load they head
// the ranking; diagnose-slow-query stopped at the first. Each entry now says
// whether explainQuery will take it, by the rule explainQuery itself applies.
TEST_F(PgssMCPServerTest, StatementStatsSaysWhichStatementsHaveAPlan) {
  {
    pqxx::connection c(url);
    pqxx::nontransaction n(c);
    n.exec("CREATE TABLE IF NOT EXISTS public.zzz_explainable_marker (id int)");
    n.exec("ALTER TABLE public.zzz_explainable_marker ADD COLUMN IF NOT EXISTS note text");
    n.exec("SELECT count(*) AS zzz_explainable_marker FROM public.zzz_explainable_marker");
  }
  json r = srv->call_statement_stats(5000);
  ASSERT_FALSE(r.contains("error")) << r.dump(2).substr(0, 400);
  bool utility = false, planned = false;
  for (const auto& st : r["statements"]) {
    ASSERT_TRUE(st.contains("explainable")) << st.dump();
    if (!st["query"].is_string()) { EXPECT_TRUE(st["explainable"].is_null()); continue; }
    const std::string q = st["query"].get<std::string>();
    if (q.find("zzz_explainable_marker") == std::string::npos) continue;
    if (q.rfind("ALTER TABLE", 0) == 0) { utility = true; EXPECT_EQ(st["explainable"], false) << q; }
    if (q.rfind("SELECT count(*) AS zzz_explainable_marker", 0) == 0) {
      planned = true; EXPECT_EQ(st["explainable"], true) << q;
    }
    // And the two tools agree: what is marked false, explainQuery refuses.
    if (st["explainable"] == false) {
      EXPECT_THROW(srv->call_explain_query(st["query_id"].get<std::string>(), "", json::array(), false, 0),
                   std::runtime_error) << q;
    }
  }
  EXPECT_TRUE(planned) << "the seeded SELECT was not found";
  // track_utility is on by default; where it is off there is nothing to mark.
  if (!utility) GTEST_SKIP() << "no utility statement was tracked (track_utility off?)";
}

// A typed literal is the one constant pg_stat_statements normalises into
// text that is not SQL: DATE '2026-09-14' is recorded as DATE $1. Through 4.6
// the answer blamed track_activity_query_size, on a statement that had not
// been truncated.
TEST_F(PgssMCPServerTest, AStatementWithATypedLiteralIsNotCalledTruncated) {
  {
    pqxx::connection c(url);
    pqxx::work t(c);
    t.exec("SELECT count(*) AS zzz_typed_literal_marker FROM pg_class "
           "WHERE DATE '2026-09-14' > DATE '2026-01-01'");
    t.commit();
  }
  std::string qid, recorded;
  {
    pqxx::connection c(url);
    pqxx::work t(c);
    pqxx::result r = t.exec(
      "SELECT queryid::text, query FROM extensions.pg_stat_statements "
      "WHERE query ILIKE '%zzz_typed_literal_marker%' AND query NOT ILIKE '%pg_stat_statements%' "
      "ORDER BY total_exec_time DESC LIMIT 1");
    if (!r.empty()) { qid = r[0][0].as<std::string>(); recorded = r[0][1].as<std::string>(); }
  }
  if (qid.empty()) GTEST_SKIP() << "could not seed the statement";
  // The premise, checked: the constant went and the type name stayed.
  ASSERT_NE(recorded.find("DATE $1"), std::string::npos) << recorded;

  json r = srv->call_explain_query(qid, "", json::array(), false, 0);
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("typed literal"), std::string::npos) << r.dump(2);
  EXPECT_NE(r["error"].get<std::string>().find("DATE $1"), std::string::npos) << r.dump(2);
  const std::string hint = r.value("hint", "");
  EXPECT_NE(hint.find("type name"), std::string::npos) << hint;
  EXPECT_NE(hint.find("'sql' argument"), std::string::npos) << hint;
  EXPECT_EQ(hint.find("track_activity_query_size"), std::string::npos) << hint;

  // A statement that really is cut short still gets the truncation hint,
  // and so does one whose parameter merely follows a keyword: AT TIME ZONE $1
  // is an ordinary parameter, and LIMIT $1 is not a type.
  for (const char* q : {"SELECT count(*) FROM pg_class WHERE",
                        "SELECT now() AT TIME ZONE $1 FROM pg_class WHERE",
                        "SELECT relname FROM pg_class LIMIT $1 WHERE"}) {
    json cut = srv->call_explain_query("", q, json::array(), false, 0);
    ASSERT_TRUE(cut.contains("error")) << q << cut.dump(2);
    EXPECT_EQ(cut["error"].get<std::string>().find("typed literal"), std::string::npos)
        << q << cut.dump(2);
  }
  // The two-word forms are recognised by their first word too.
  json tz = srv->call_explain_query("", "SELECT TIMESTAMP WITH TIME ZONE $1", json::array(), false, 0);
  ASSERT_TRUE(tz.contains("error")) << tz.dump(2);
  EXPECT_NE(tz["error"].get<std::string>().find("typed literal"), std::string::npos) << tz.dump(2);
}

// --- connection config ---

namespace {

// Writes an INI to a unique temp path with the given mode and removes it on
// destruction, so permission-sensitive tests cannot leak state between runs.
class TempIni {
public:
  TempIni(const std::string& body, mode_t mode = 0600) {
    path_ = fresh_temp_path("pg_licht_test", ".ini");
    std::ofstream out(path_);
    out << body;
    out.close();
    set_mode(path_, mode);
  }
  ~TempIni() { std::error_code ec; std::filesystem::remove(path_, ec); }
  const std::string& path() const { return path_; }
private:
  std::string path_;
};

pglicht::ConnectionRegistry load(const std::string& body, mode_t mode = 0600) {
  TempIni ini(body, mode);
  return pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test");
}

}  // namespace

TEST(ConnectionConfigTest, ParsesNamedSections) {
  auto reg = load("[default]\nhost = localhost\nport = 5432\ndbname = one\n"
                  "\n[other]\ndbname = two\nuser = bob\n");
  EXPECT_EQ(reg.default_name(), "default");
  ASSERT_EQ(reg.names().size(), 2u);
  EXPECT_EQ(reg.get("other").dbname, "two");
  EXPECT_EQ(reg.get("other").user, "bob");
  EXPECT_NE(reg.get("default").conninfo.find("dbname=one"), std::string::npos);
}

// host_reserved_mb: per connection, inherited from an instance section like
// the RAM it is counted against, never passed to libpq, and a positive
// integer of megabytes or nothing.
TEST(ConnectionConfigTest, ReservedMemoryIsReadAndInherited) {
  auto reg = load("[own]\ndbname = x\nhost_ram_mb = 32768\nhost_reserved_mb = 8192\n"
                  "[member]\ndbname = y\ninstance = pg-01\n"
                  "[instance:pg-01]\nhost_ram_mb = 65536\nhost_reserved_mb = 4096\n");
  EXPECT_EQ(reg.get("own").capacity.reserved_mb, 8192);
  EXPECT_EQ(reg.get("own").conninfo.find("host_reserved_mb"), std::string::npos);
  EXPECT_EQ(reg.get("member").capacity.reserved_mb, 4096);
  EXPECT_THROW(load("[own]\ndbname = x\nhost_reserved_mb = 8GB\n"), std::runtime_error);
}

TEST(ConnectionConfigTest, AppendsApplicationName) {
  auto reg = load("[default]\ndbname = one\n");
  EXPECT_NE(reg.get("default").conninfo.find("application_name=pg-licht-test"),
            std::string::npos);
}

TEST(ConnectionConfigTest, RespectsExplicitApplicationName) {
  auto reg = load("[default]\ndbname = one\napplication_name = custom\n");
  const std::string& ci = reg.get("default").conninfo;
  EXPECT_NE(ci.find("application_name=custom"), std::string::npos);
  EXPECT_EQ(ci.find("pg-licht-test"), std::string::npos);
}

TEST(ConnectionConfigTest, ServiceAloneIsValid) {
  auto reg = load("[prod]\nservice = mysvc\n");
  EXPECT_EQ(reg.get("prod").service, "mysvc");
  EXPECT_NE(reg.get("prod").conninfo.find("service=mysvc"), std::string::npos);
}

TEST(ConnectionConfigTest, ServiceCombinesWithExplicitKeys) {
  auto reg = load("[staging]\nservice = mysvc\ndbname = override\n");
  EXPECT_EQ(reg.get("staging").service, "mysvc");
  EXPECT_EQ(reg.get("staging").dbname, "override");
}

TEST(ConnectionConfigTest, SectionWithNeitherServiceNorDbnameIsRejected) {
  // The section name must appear in the message, so the operator knows which
  // one to fix rather than getting a bare libpq failure at connect time.
  try {
    load("[broken]\nhost = localhost\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("broken"), std::string::npos);
  }
}

TEST(ConnectionConfigTest, GroupReadableFileIsRejected) {
#ifdef _WIN32
  GTEST_SKIP() << "Windows: the file's mode is not tested, as libpq does not test its own";
#endif
  try {
    load("[default]\ndbname = one\npassword = hunter2\n", 0644);
    FAIL() << "expected a permission rejection";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("chmod 600"), std::string::npos);
  }
}

TEST(ConnectionConfigTest, OptionsKeyIsRejectedWithPgBouncerExplanation) {
  // PgBouncer refuses GUCs in the startup packet, so this would fail only at
  // connect time against the pooler this server targets.
  try {
    load("[default]\ndbname = one\noptions = -c statement_timeout=1000\n");
    FAIL() << "expected 'options' to be rejected";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("PgBouncer"), std::string::npos);
    // Rejecting the only obvious workaround obliges the message to name the
    // supported one. Until 3.2.1 it claimed a SET LOCAL statement_timeout that
    // only explainQuery ever issued, which sent the reader looking for a
    // setting that was not being applied.
    EXPECT_NE(msg.find("statement_timeout_ms"), std::string::npos) << msg;
  }
}

TEST(ConnectionConfigTest, UnknownConnectionNameListsConfiguredOnes) {
  auto reg = load("[default]\ndbname = one\n\n[other]\ndbname = two\n");
  try {
    reg.get("nope");
    FAIL() << "expected unknown connection to throw";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("nope"), std::string::npos);
    EXPECT_NE(msg.find("other"), std::string::npos);
  }
}

// A [default] that was skipped stays the default: a call naming no connection
// gets its reason rather than going quietly to some other database.
TEST(ConnectionConfigTest, ASkippedDefaultIsNotReplacedByAnotherSection) {
  auto reg = load("[default]\nkind = pgpool\nhost = h\ndbname = d\n\n[prod]\ndbname = prod\n");
  EXPECT_EQ(reg.default_name(), "default");
  try {
    reg.get("");
    FAIL() << "the default resolved to another section";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("pgpool"), std::string::npos) << e.what();
  }
}

// A route through a pooler is looked up by the database name, so a section
// declaring one must set it -- a service's dbname is never read.
TEST(ConnectionConfigTest, APoolerRouteNeedsItsOwnDbname) {
  auto reg = load("[pool]\nkind = pgbouncer\nport = 6432\n\n[svc]\nservice = x\npooler = pool\n"
                  "\n[ok]\ndbname = d\n");
  ASSERT_EQ(reg.invalid().size(), 1u);
  EXPECT_EQ(reg.invalid()[0].first, "svc");
  EXPECT_NE(reg.invalid()[0].second.find("no dbname"), std::string::npos) << reg.invalid()[0].second;
}

// The text entry points the fuzzers use parse exactly as the file ones do --
// shown on the files the project ships.
TEST(ConnectionConfigTest, TextAndFileParsingAgree) {
  std::ifstream f(PGLICHT_EXAMPLE_INI);
  std::stringstream text;
  text << f.rdbuf();
  // Through a private copy: the checked-out example is group-readable, which
  // the file path rightly refuses.
  TempIni copy(text.str());
  auto from_file = pglicht::ConnectionRegistry::from_ini(copy.path(), "t");
  auto from_text = pglicht::ConnectionRegistry::from_ini_text(text.str(), "example.ini", "t");
  EXPECT_EQ(from_file.names(), from_text.names());
  EXPECT_EQ(from_file.default_name(), from_text.default_name());
  for (const auto& n : from_file.names())
    EXPECT_EQ(from_file.get(n).conninfo, from_text.get(n).conninfo) << n;

  std::ifstream bf(PGLICHT_EXAMPLE_BUDGETS);
  std::stringstream btext;
  btext << bf.rdbuf();
  TempIni bcopy(btext.str());   // the checkout's copy is group-writable
  const auto b1 = pglicht::Budgets::load(bcopy.path());
  const auto b2 = pglicht::Budgets::parse_text(btext.str(), "budgets.example.ini");
  EXPECT_EQ(b1.payload_max_kb, b2.payload_max_kb);
  EXPECT_EQ(b1.analyze_memory_percent, b2.analyze_memory_percent);
  EXPECT_EQ(b1.analyze_vcpus_per_worker, b2.analyze_vcpus_per_worker);
  // The file path keeps its own rules: text has no mode to check.
  EXPECT_THROW(pglicht::ConnectionRegistry::from_ini_text("", "empty", "t"), std::runtime_error);
}

// A call naming no connection is a database question, and a console listed
// first would refuse every one of them.
TEST(ConnectionConfigTest, APoolerListedFirstIsNotTheDefault) {
  auto reg = load("[pool]\nkind = pgbouncer\nport = 6432\n\n[app]\ndbname = one\n");
  EXPECT_EQ(reg.default_name(), "app");
  // Only a file of nothing but poolers defaults to one.
  EXPECT_EQ(load("[pool]\nkind = pgbouncer\nport = 6432\n").default_name(), "pool");
}

TEST(ConnectionConfigTest, EmptyNameResolvesToDefault) {
  auto reg = load("[first]\ndbname = one\n\n[second]\ndbname = two\n");
  // No [default] section, so the first in file order becomes the default.
  EXPECT_EQ(reg.default_name(), "first");
  EXPECT_EQ(reg.get("").dbname, "one");
}

TEST(ConnectionConfigTest, CommentsAndQuotedValuesAreHandled) {
  auto reg = load("; leading comment\n[default]\n# another\n"
                  "dbname = one   ; trailing comment\n"
                  "password = 'has spaces; and #hash'\n");
  EXPECT_EQ(reg.get("default").dbname, "one");
  // A quoted value keeps characters that would otherwise start a comment, and
  // is re-quoted for libpq because it contains whitespace.
  EXPECT_NE(reg.get("default").conninfo.find("'has spaces; and #hash'"),
            std::string::npos);
}

TEST(ConnectionConfigTest, DuplicateSectionIsRejected) {
  EXPECT_THROW(load("[a]\ndbname = one\n[a]\ndbname = two\n"), std::exception);
}

TEST(ConnectionConfigTest, PasswordIsNotRetainedForDisplay) {
  auto reg = load("[default]\ndbname = one\npassword = hunter2\n");
  const auto& c = reg.get("default");
  // It must reach libpq via the conninfo, but never be echoed back.
  EXPECT_NE(c.conninfo.find("password=hunter2"), std::string::npos);
  EXPECT_EQ(c.host, "");
  EXPECT_EQ(c.service, "");
  EXPECT_EQ(c.dbname, "one");
}

TEST(ConnectionConfigTest, FromUrlBuildsASingleDefault) {
  auto reg = pglicht::ConnectionRegistry::from_url("port=5555 dbname=x", "app/1");
  EXPECT_EQ(reg.default_name(), "default");
  EXPECT_EQ(reg.names().size(), 1u);
  EXPECT_NE(reg.get("default").conninfo.find("application_name=app/1"),
            std::string::npos);
}

TEST(ConnectionConfigTest, HostCapacityKeysAreParsedAndKeptOutOfTheConninfo) {
  auto reg = load("[default]\ndbname = one\nhost_ram_mb = 65536\nhost_vcpus = 16\n"
                  "host_storage = local nvme\nhost_note = shared with the app server\n");
  const auto& c = reg.get("default");
  EXPECT_EQ(c.capacity.ram_mb, 65536);
  EXPECT_EQ(c.capacity.vcpus, 16);
  EXPECT_EQ(c.capacity.storage, "local nvme");
  EXPECT_EQ(c.capacity.note, "shared with the app server");
  EXPECT_EQ(c.capacity.source, "config file");
  // libpq would reject the whole conninfo over an unknown keyword, so these
  // must be consumed here rather than passed through.
  EXPECT_EQ(c.conninfo.find("host_ram_mb"), std::string::npos);
  EXPECT_EQ(c.conninfo.find("host_vcpus"), std::string::npos);
  EXPECT_EQ(c.conninfo.find("nvme"), std::string::npos);
}

TEST(ConnectionConfigTest, HostCapacityIsUnsetWhenNotDeclared) {
  auto reg = load("[default]\ndbname = one\n");
  const auto& c = reg.get("default");
  EXPECT_FALSE(c.capacity.configured());
  EXPECT_EQ(c.capacity.ram_mb, 0);
  EXPECT_EQ(c.capacity.source, "");
}

TEST(ConnectionConfigTest, NonNumericHostRamIsRejectedNamingTheSection) {
  // "64GB" where megabytes are meant would be off by three orders of
  // magnitude and silently invalidate every ratio derived from it.
  try {
    load("[prod]\ndbname = one\nhost_ram_mb = 64GB\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("prod"), std::string::npos);
    EXPECT_NE(msg.find("host_ram_mb"), std::string::npos);
    EXPECT_NE(msg.find("64GB"), std::string::npos);
  }
}

TEST(ConnectionConfigTest, ZeroOrNegativeHostVcpusIsRejected) {
  EXPECT_THROW(load("[default]\ndbname = one\nhost_vcpus = 0\n"), std::exception);
  EXPECT_THROW(load("[default]\ndbname = one\nhost_vcpus = -4\n"), std::exception);
}

TEST(ConnectionConfigTest, HostCapacityComesFromTheEnvironmentForASingleConnection) {
  ::setenv("PG_LICHT_HOST_RAM_MB", "8192", 1);
  ::setenv("PG_LICHT_HOST_VCPUS", "4", 1);
  ::setenv("PG_LICHT_HOST_STORAGE", "gp3", 1);
  auto reg = pglicht::ConnectionRegistry::from_url("dbname=x", "app/1");
  ::unsetenv("PG_LICHT_HOST_RAM_MB");
  ::unsetenv("PG_LICHT_HOST_VCPUS");
  ::unsetenv("PG_LICHT_HOST_STORAGE");

  const auto& c = reg.get("default");
  EXPECT_EQ(c.capacity.ram_mb, 8192);
  EXPECT_EQ(c.capacity.vcpus, 4);
  EXPECT_EQ(c.capacity.storage, "gp3");
  EXPECT_EQ(c.capacity.source, "environment");
}

TEST(ConnectionConfigTest, EnvironmentHostCapacityDoesNotLeakIntoTheConninfo) {
  ::setenv("PG_LICHT_HOST_RAM_MB", "8192", 1);
  auto reg = pglicht::ConnectionRegistry::from_url("dbname=x", "app/1");
  ::unsetenv("PG_LICHT_HOST_RAM_MB");
  EXPECT_EQ(reg.get("default").conninfo.find("8192"), std::string::npos);
}

TEST(ConnectionConfigTest, FromUrlLeavesUriFormUntouched) {
  // libpq parses URI forms itself; appending keywords would corrupt them.
  auto reg = pglicht::ConnectionRegistry::from_url("postgresql://h/db", "app/1");
  EXPECT_EQ(reg.get("default").conninfo, "postgresql://h/db");
}

// --- the statement ceiling ---

TEST(ConnectionConfigTest, StatementTimeoutDefaultsWhenNotDeclared) {
  auto reg = load("[default]\ndbname = one\n");
  EXPECT_EQ(reg.get("default").statement_timeout_ms,
            pglicht::kDefaultStatementTimeoutMs);
}

TEST(ConnectionConfigTest, StatementTimeoutIsPerConnectionAndKeptOutOfTheConninfo) {
  // The ceiling that suits a catalog browsed over a WAN link is not the one
  // that suits a deliberate pgstattuple scan, so it is declared per section.
  auto reg = load("[fast]\ndbname = one\nstatement_timeout_ms = 5000\n"
                  "[slow]\ndbname = two\nstatement_timeout_ms = 900000\n");
  EXPECT_EQ(reg.get("fast").statement_timeout_ms, 5000);
  EXPECT_EQ(reg.get("slow").statement_timeout_ms, 900000);
  // statement_timeout is a GUC, not a libpq keyword: passed through, it would
  // make libpq reject the entire conninfo.
  EXPECT_EQ(reg.get("fast").conninfo.find("statement_timeout"), std::string::npos);
  EXPECT_EQ(reg.get("slow").conninfo.find("900000"), std::string::npos);
}

TEST(ConnectionConfigTest, ZeroStatementTimeoutDisablesTheCeiling) {
  // Unlike the capacity keys, 0 is a value here rather than a typo: it is how
  // an operator restores the unbounded behaviour of 3.2.0 and earlier.
  auto reg = load("[default]\ndbname = one\nstatement_timeout_ms = 0\n");
  EXPECT_EQ(reg.get("default").statement_timeout_ms, 0);
}

TEST(ConnectionConfigTest, NonNumericStatementTimeoutIsRejectedNamingTheSection) {
  try {
    load("[prod]\ndbname = one\nstatement_timeout_ms = 30s\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("prod"), std::string::npos);
    EXPECT_NE(msg.find("statement_timeout_ms"), std::string::npos);
    EXPECT_NE(msg.find("30s"), std::string::npos);
  }
}

TEST(ConnectionConfigTest, AnOversizedStatementTimeoutIsRejectedRatherThanNarrowed) {
  // statement_timeout is an int GUC. Narrowing past INT_MAX would turn "wait
  // essentially forever" into a few seconds, which is the one direction an
  // operator must never be surprised in.
  try {
    load("[prod]\ndbname = one\nstatement_timeout_ms = 99999999999\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("2147483647"), std::string::npos) << msg;
    EXPECT_NE(msg.find("prod"), std::string::npos) << msg;
  }
}

TEST(ConnectionConfigTest, StatementTimeoutComesFromTheEnvironmentForASingleConnection) {
  ::setenv("PG_LICHT_STATEMENT_TIMEOUT_MS", "7500", 1);
  auto reg = pglicht::ConnectionRegistry::from_url("dbname=x", "app/1");
  ::unsetenv("PG_LICHT_STATEMENT_TIMEOUT_MS");
  EXPECT_EQ(reg.get("default").statement_timeout_ms, 7500);
  EXPECT_EQ(reg.get("default").conninfo.find("7500"), std::string::npos);
}

TEST(ConnectionConfigTest, StatementTimeoutFallsBackToTheDefaultWithoutTheEnvironment) {
  ::unsetenv("PG_LICHT_STATEMENT_TIMEOUT_MS");
  auto reg = pglicht::ConnectionRegistry::from_url("dbname=x", "app/1");
  EXPECT_EQ(reg.get("default").statement_timeout_ms,
            pglicht::kDefaultStatementTimeoutMs);
}

// --- connection topology ---

TEST(ConnectionTopologyTest, TheShippedExampleFileParses) {
  // The example is documentation that runs: if the parser gains a rule the
  // example violates, this fails rather than shipping a file that would be
  // rejected on the reader's first attempt.
  //
  // Parsed through a copy at mode 0600, not in place. Git records only the
  // executable bit, so a checkout gets whatever the umask gives -- 0644 on a
  // CI runner -- and from_ini refuses a group-readable config on the ~/.pgpass
  // rule. That refusal is correct and has its own test; what this one is about
  // is the content.
  std::ifstream in(PGLICHT_EXAMPLE_INI);
  ASSERT_TRUE(in) << "cannot read " << PGLICHT_EXAMPLE_INI;
  std::stringstream body;
  body << in.rdbuf();
  ASSERT_FALSE(body.str().empty());

  TempIni copy(body.str());
  auto reg = pglicht::ConnectionRegistry::from_ini(copy.path(), "pg-licht-test");

  EXPECT_EQ(reg.names().size(), 5u);
  // Two declared instances plus one inferred from a shared host and port.
  EXPECT_EQ(reg.instances().size(), 3u);
  EXPECT_EQ(reg.replication_groups().size(), 2u);

  EXPECT_EQ(reg.get("app_dev").instance_source, "inferred");
  EXPECT_EQ(reg.get("app_prod").instance_source, "declared");
  // Capacity declared once on the instance reaches its members.
  EXPECT_EQ(reg.get("app_prod").capacity.ram_mb, 65536);
  EXPECT_EQ(reg.get("app_prod").capacity.source, "instance section");
  // A replica on a deliberately smaller box: proof that inheritance follows
  // the instance and not the replication group.
  EXPECT_EQ(reg.get("app_ro").capacity.ram_mb, 16384);

  // A group spans instances, which is what groups are for.
  EXPECT_EQ(reg.members("group", "app").size(), 3u);
}



TEST(ConnectionTopologyTest, ParsesTheThreeAxesAndKeepsThemOutOfTheConninfo) {
  auto reg = load("[billing_prod]\ndbname = billing\ninstance = pg-prod-01\n"
                  "replication_group = billing-ha\ngroup = prod, billing\n");
  const auto& c = reg.get("billing_prod");
  EXPECT_EQ(c.instance, "pg-prod-01");
  EXPECT_EQ(c.instance_source, "declared");
  EXPECT_EQ(c.replication_group, "billing-ha");
  ASSERT_EQ(c.groups.size(), 2u);
  EXPECT_EQ(c.groups[0], "prod");
  EXPECT_EQ(c.groups[1], "billing");
  // libpq rejects the whole conninfo over an unknown keyword, so all three
  // must be consumed rather than passed through.
  EXPECT_EQ(c.conninfo.find("instance"), std::string::npos);
  EXPECT_EQ(c.conninfo.find("replication_group"), std::string::npos);
  EXPECT_EQ(c.conninfo.find("group"), std::string::npos);
}

TEST(ConnectionTopologyTest, IndexesMembersInFileOrder) {
  auto reg = load("[c]\ndbname = c\ninstance = i1\n"
                  "[a]\ndbname = a\ninstance = i1\n"
                  "[b]\ndbname = b\ninstance = i2\n");
  const auto& m = reg.members("instance", "i1");
  ASSERT_EQ(m.size(), 2u);
  EXPECT_EQ(m[0], "c");   // file order, not alphabetical
  EXPECT_EQ(m[1], "a");
  EXPECT_EQ(reg.instances().size(), 2u);
}

TEST(ConnectionTopologyTest, UnknownTopologyNameListsConfiguredOnes) {
  auto reg = load("[a]\ndbname = a\ngroup = prod\n");
  try {
    reg.members("group", "dev");
    FAIL() << "expected unknown group to throw";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("dev"), std::string::npos);
    EXPECT_NE(msg.find("prod"), std::string::npos);
  }
}

TEST(ConnectionTopologyTest, TrailingCommaInAGroupListIsRejected) {
  // Silently dropping it would leave a group the operator believes exists but
  // that no connection is a member of.
  EXPECT_THROW(load("[a]\ndbname = a\ngroup = prod,\n"), std::exception);
  EXPECT_THROW(load("[a]\ndbname = a\ngroup = prod,,dev\n"), std::exception);
}

TEST(ConnectionTopologyTest, RepeatedGroupKeysAccumulateAndDeduplicate) {
  auto reg = load("[a]\ndbname = a\ngroup = prod\ngroup = billing, prod\n");
  const auto& g = reg.get("a").groups;
  ASSERT_EQ(g.size(), 2u);
  EXPECT_EQ(g[0], "prod");
  EXPECT_EQ(g[1], "billing");
}

TEST(ConnectionTopologyTest, RepeatedInstanceKeyIsRejected) {
  EXPECT_THROW(load("[a]\ndbname = a\ninstance = i1\ninstance = i2\n"), std::exception);
  EXPECT_THROW(load("[a]\ndbname = a\nreplication_group = r\nreplication_group = s\n"),
               std::exception);
}

TEST(ConnectionTopologyTest, EmptyTopologyValueIsRejected) {
  EXPECT_THROW(load("[a]\ndbname = a\ninstance =\n"), std::exception);
}

TEST(ConnectionTopologyTest, OneNameMayNotLabelTwoAxes) {
  // An agent passing the right name to the wrong argument would otherwise
  // sweep a different set of databases with nothing in the payload to say so.
  try {
    load("[a]\ndbname = a\ninstance = shared\n"
         "[b]\ndbname = b\ngroup = shared\n");
    FAIL() << "expected a cross-axis rejection";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("shared"), std::string::npos);
    EXPECT_NE(msg.find("instance"), std::string::npos);
    EXPECT_NE(msg.find("group"), std::string::npos);
  }
}

TEST(ConnectionTopologyTest, InstanceSectionIsNotAConnectionEvenWhenWrittenFirst) {
  // order_ used to take every section, so a reserved section placed first
  // would have become the default connection.
  auto reg = load("[instance:pg-01]\nhost_ram_mb = 65536\n"
                  "[app]\ndbname = app\ninstance = pg-01\n");
  EXPECT_EQ(reg.default_name(), "app");
  ASSERT_EQ(reg.names().size(), 1u);
  EXPECT_EQ(reg.names()[0], "app");
  EXPECT_THROW(reg.get("instance:pg-01"), std::exception);
}

TEST(ConnectionTopologyTest, InstanceCapacityIsInheritedByMembers) {
  auto reg = load("[instance:pg-01]\nhost_ram_mb = 65536\nhost_vcpus = 16\n"
                  "host_storage = local nvme\n"
                  "[a]\ndbname = a\ninstance = pg-01\n"
                  "[b]\ndbname = b\ninstance = pg-01\n");
  for (const char* n : {"a", "b"}) {
    const auto& c = reg.get(n);
    EXPECT_EQ(c.capacity.ram_mb, 65536) << n;
    EXPECT_EQ(c.capacity.vcpus, 16) << n;
    EXPECT_EQ(c.capacity.storage, "local nvme") << n;
    EXPECT_EQ(c.capacity.source, "instance section") << n;
  }
  EXPECT_EQ(reg.instance_capacity("pg-01").ram_mb, 65536);
}

TEST(ConnectionTopologyTest, ExplicitCapacityWinsOverTheInstanceSection) {
  auto reg = load("[instance:pg-01]\nhost_ram_mb = 65536\nhost_vcpus = 16\n"
                  "[a]\ndbname = a\ninstance = pg-01\nhost_ram_mb = 1024\n");
  const auto& c = reg.get("a");
  EXPECT_EQ(c.capacity.ram_mb, 1024);          // the connection's own value
  EXPECT_EQ(c.capacity.vcpus, 16);             // still inherited
  EXPECT_EQ(c.capacity.source, "config file + instance section");
}

TEST(ConnectionTopologyTest, InstanceSectionRejectsConnectionKeys) {
  try {
    load("[instance:pg-01]\ndbname = oops\n[a]\ndbname = a\ninstance = pg-01\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    std::string msg = e.what();
    EXPECT_NE(msg.find("pg-01"), std::string::npos);
    EXPECT_NE(msg.find("dbname"), std::string::npos);
  }
}

TEST(ConnectionTopologyTest, UnclaimedInstanceSectionIsRejected) {
  // The symptom otherwise is capacity silently missing from every ratio.
  try {
    load("[instance:typo]\nhost_ram_mb = 65536\n"
         "[a]\ndbname = a\ninstance = pg-01\n");
    FAIL() << "expected a rejection";
  } catch (const std::exception& e) {
    EXPECT_NE(std::string(e.what()).find("typo"), std::string::npos);
  }
}

TEST(ConnectionTopologyTest, CapacityIsNotInheritedThroughAnInferredInstance) {
  // Inheritance follows a declared instance only. Here the two connections
  // share an endpoint and would be inferred into "h:5432", but the section
  // naming that endpoint is claimed by nobody -- and is rejected as such.
  EXPECT_THROW(load("[instance:h:5432]\nhost_ram_mb = 65536\n"
                    "[a]\nhost = h\nport = 5432\ndbname = a\n"
                    "[b]\nhost = h\nport = 5432\ndbname = b\n"),
               std::exception);
}

TEST(ConnectionTopologyTest, InstanceIsInferredFromAnIdenticalHostAndPort) {
  auto reg = load("[a]\nhost = h1\nport = 5432\ndbname = a\n"
                  "[b]\nhost = h1\nport = 5432\ndbname = b\n");
  EXPECT_EQ(reg.get("a").instance, "h1:5432");
  EXPECT_EQ(reg.get("a").instance_source, "inferred");
  EXPECT_EQ(reg.members("instance", "h1:5432").size(), 2u);
}

TEST(ConnectionTopologyTest, InferenceNeedsBothHostAndPortAndMoreThanOneMember) {
  // A single connection on an endpoint is not evidence of anything.
  auto lone = load("[a]\nhost = h1\nport = 5432\ndbname = a\n");
  EXPECT_EQ(lone.get("a").instance, "");

  // Many instances can run on one host as long as their ports differ, so the
  // host alone must not group them.
  auto ports = load("[a]\nhost = h1\nport = 5432\ndbname = a\n"
                    "[b]\nhost = h1\nport = 5433\ndbname = b\n");
  EXPECT_EQ(ports.get("a").instance, "");
  EXPECT_EQ(ports.get("b").instance, "");

  // No port at all is not an endpoint.
  auto noport = load("[a]\nhost = h1\ndbname = a\n[b]\nhost = h1\ndbname = b\n");
  EXPECT_EQ(noport.get("a").instance, "");
}

TEST(ConnectionTopologyTest, ServiceConnectionsAreNeverInferred) {
  // The service file is deliberately not expanded, so host and port are
  // unknown here and any grouping would be a guess.
  auto reg = load("[a]\nservice = svc\nhost = h1\nport = 5432\n"
                  "[b]\nservice = svc\nhost = h1\nport = 5432\n");
  EXPECT_EQ(reg.get("a").instance, "");
  EXPECT_EQ(reg.get("b").instance, "");
}

TEST(ConnectionTopologyTest, ADeclaredInstanceIsNeverOverwrittenByInference) {
  auto reg = load("[a]\nhost = h1\nport = 5432\ndbname = a\ninstance = declared\n"
                  "[b]\nhost = h1\nport = 5432\ndbname = b\n");
  EXPECT_EQ(reg.get("a").instance, "declared");
  EXPECT_EQ(reg.get("a").instance_source, "declared");
  EXPECT_EQ(reg.get("b").instance, "");   // one remaining member is not evidence
}

TEST(ConnectionTopologyTest, ConnectionsWithoutTopologyKeepEmptyIndexes) {
  auto reg = load("[a]\ndbname = a\n");
  EXPECT_TRUE(reg.instances().empty());
  EXPECT_TRUE(reg.replication_groups().empty());
  EXPECT_TRUE(reg.groups().empty());
  EXPECT_EQ(reg.get("a").instance_source, "");
}

// --- tool classification and annotations ---

TEST_F(PostgresMCPServerTest, EveryToolIsClassified) {
  // The fan-out rules read the scope table. A tool missing from it would be
  // silently ineligible for every sweep, which is invisible from the outside.
  json tools = srv->call_tools_list();
  ASSERT_FALSE(tools.empty());
  for (const auto& t : tools) {
    const std::string name = t.value("name", "");
    // scope_note() returns "" only for the registry tools; every other tool
    // must have said something about where its answer varies.
    const bool registry = (name == "listConnections" || name == "listTopology" ||
                           name == "verifyTopology");
    const std::string d = t.value("description", "");
    if (!registry) {
      const bool classified =
          d.find("instance-wide") != std::string::npos ||
          d.find("byte-identical here") != std::string::npos ||
          d.find("each server's own") != std::string::npos ||
          d.find("Never runs across more than one connection") != std::string::npos ||
          d.find("Reads a PgBouncer admin console") != std::string::npos;
      EXPECT_TRUE(classified) << name << " carries no scope note: " << d;
      // And the note is a sentence of its own, not run into the one before.
      for (const char* opener : {" This reading is instance-wide",
                                 " A physical replica is byte-identical",
                                 " The counters here are each server's own",
                                 " Never runs across more than one connection",
                                 " Reads a PgBouncer admin console"}) {
        const auto at = d.find(opener);
        if (at != std::string::npos && at > 0) {
          EXPECT_TRUE(d[at - 1] == '.' || d[at - 1] == '!' || d[at - 1] == '?')
              << name << " runs into its scope note: ..." << d.substr(at > 40 ? at - 40 : 0, 80);
        }
      }
    }
  }
}

TEST_F(PostgresMCPServerTest, LegacyClientsSeeNoAnnotationsOrTitles) {
  // annotations arrived in 2025-03-26 and title in 2025-06-18. Sending either
  // to a 2024-11-05 client would change bytes 3.1.1 promised.
  json tools = srv->call_tools_list("2024-11-05");
  ASSERT_FALSE(tools.empty());
  for (const auto& t : tools) {
    EXPECT_FALSE(t.contains("annotations")) << t.value("name", "");
    EXPECT_FALSE(t.contains("title")) << t.value("name", "");
  }
}

TEST_F(PostgresMCPServerTest, AnnotationsAppearForClientsThatUnderstandThem) {
  json tools = srv->call_tools_list("2025-03-26");
  ASSERT_FALSE(tools.empty());
  int explain_seen = 0;
  for (const auto& t : tools) {
    const std::string name = t.value("name", "");
    ASSERT_TRUE(t.contains("annotations")) << name;
    const json& a = t["annotations"];
    // Honest because every statement runs in a read-only transaction.
    EXPECT_TRUE(a["readOnlyHint"].get<bool>()) << name;
    EXPECT_FALSE(a["destructiveHint"].get<bool>()) << name;
    EXPECT_FALSE(a["openWorldHint"].get<bool>()) << name;
    // title belongs to a later revision and must not appear yet.
    EXPECT_FALSE(t.contains("title")) << name;

    if (name == "explainQuery") {
      explain_seen++;
      // With analyze:true it really executes; the plan is proven free of any
      // ModifyTable node first, so it cannot mutate, but it is not idempotent.
      ASSERT_TRUE(a.contains("idempotentHint")) << t.dump(2);
      EXPECT_FALSE(a["idempotentHint"].get<bool>());
    } else {
      EXPECT_FALSE(a.contains("idempotentHint")) << name;
    }
  }
  EXPECT_EQ(explain_seen, 1);
}

// --- 4.0.0 outputSchema ---

namespace {

// A validator for exactly the JSON Schema subset these declarations use:
// "type" (a name or a list of names) and "properties". Nothing here uses
// "required" and every schema sets additionalProperties true, so conformance
// reduces to "the top level is an object, and every declared property that is
// present has one of its declared types". That is the whole drift risk: a
// field whose type changes under a declared schema turns a working call into a
// client-side validation error, which is what the roadmap warns about.
bool json_type_matches(const json& v, const std::string& t) {
  if (t == "null")    return v.is_null();
  if (t == "object")  return v.is_object();
  if (t == "array")   return v.is_array();
  if (t == "string")  return v.is_string();
  if (t == "boolean") return v.is_boolean();
  if (t == "integer") return v.is_number_integer();
  if (t == "number")  return v.is_number();
  return false;
}

bool conforms(const json& value, const json& schema, std::string& why) {
  if (schema.contains("type")) {
    const json& t = schema["type"];
    bool ok = false;
    if (t.is_string()) ok = json_type_matches(value, t.get<std::string>());
    else for (const auto& one : t) if (json_type_matches(value, one.get<std::string>())) ok = true;
    if (!ok) { why = std::string("expected ") + t.dump() + ", got " + value.type_name(); return false; }
  }
  if (schema.contains("properties") && value.is_object()) {
    for (auto& [key, sub] : schema["properties"].items()) {
      if (!value.contains(key)) continue;   // nothing is required, by design
      std::string inner;
      if (!conforms(value[key], sub, inner)) { why = key + ": " + inner; return false; }
    }
  }
  return true;
}

}  // namespace

TEST_F(PostgresMCPServerTest, EveryToolDeclaresAnOutputSchema) {
  // Declaring one for 55 tools and not the 56th reads to a client as "that one
  // is unstructured", which is worse than declaring none at all.
  json tools = srv->call_tools_list("2025-06-18");
  ASSERT_FALSE(tools.empty());
  for (const auto& t : tools) {
    const std::string name = t.value("name", "");
    ASSERT_TRUE(t.contains("outputSchema")) << name << " declares no outputSchema";
    EXPECT_EQ(t["outputSchema"]["type"], "object") << name;
    // structuredContent may only be an object, so no schema may say otherwise.
    EXPECT_TRUE(t["outputSchema"].value("additionalProperties", false))
        << name << " forbids additional properties, which a catalog will grow";
    EXPECT_FALSE(t["outputSchema"].contains("required"))
        << name << " marks a field required; a version-conditional payload cannot";
  }
}

TEST_F(PostgresMCPServerTest, OutputSchemaStartsAtTheRevisionThatDefinedIt) {
  for (const char* proto : {"2024-11-05", "2025-03-26"})
    for (const auto& t : srv->call_tools_list(proto))
      EXPECT_FALSE(t.contains("outputSchema")) << proto << " " << t.value("name", "");
  for (const auto& t : srv->call_tools_list("2025-06-18"))
    EXPECT_TRUE(t.contains("outputSchema")) << t.value("name", "");
}

TEST_F(PostgresMCPServerTest, RealPayloadsConformToTheirDeclaredSchema) {
  // The test that makes the declarations safe to ship. A schema that drifts
  // from the payload turns a previously-working call into a validation error
  // on the client, and that failure would be invisible from here otherwise.
  json tools = srv->call_tools_list("2025-06-18");
  std::map<std::string, json> schema;
  for (const auto& t : tools) schema[t.value("name", "")] = t["outputSchema"];

  // Negotiate the revision through initialize rather than per-request _meta,
  // so this exercises the same path a real 2025-06-18 client takes.
  PostgresMCPServer modern(test_url);
  modern.call_rpc({{"jsonrpc", "2.0"}, {"id", 0}, {"method", "initialize"},
                   {"params", {{"protocolVersion", "2025-06-18"},
                               {"capabilities", json::object()},
                               {"clientInfo", {{"name", "t"}, {"version", "0"}}}}}});

  const std::vector<std::pair<std::string, json>> calls = {
    {"listSchemas",      json::object()},
    {"listTables",       {{"schema", "grocery"}}},
    {"tableDetails",     {{"schema", "grocery"}, {"table", "users"}}},
    {"tableStats",       {{"schema", "grocery"}, {"table", "users"}}},
    {"tableSize",        {{"schema", "grocery"}, {"table", "users"}}},
    {"listTableStats",   {{"schema", "grocery"}}},
    {"listTableSizes",   {{"schema", "grocery"}}},
    {"searchTables",     {{"web_search", "users"}}},
    {"listFunctions",    {{"schema", "grocery"}}},
    {"listEnums",        {{"schema", "grocery"}}},
    {"listTypes",        {{"schema", "grocery"}}},
    {"listSequences",    {{"schema", "grocery"}}},
    {"listRoles",        json::object()},
    {"listExtensions",   json::object()},
    {"listTablespaces",  json::object()},
    {"listCollations",   json::object()},
    {"listAccessMethods",json::object()},
    {"listLanguages",    json::object()},
    {"listConnections",  json::object()},
    {"listTopology",     json::object()},
    {"currentLocks",     json::object()},
    {"currentActivity",  json::object()},
    {"databaseSize",     json::object()},
    {"databaseStats",    json::object()},
    {"progressStats",    json::object()},
    {"wraparoundStatus", json::object()},
    {"checkpointStats",  json::object()},
    {"hostCapacity",     json::object()},
    {"ioStats",          json::object()},
    {"tableIOStats",     {{"schema", "grocery"}}},
    {"duplicateIndexes", {{"schema", "grocery"}}},
    {"serverSettings",   json::object()},
    {"checkKey",         {{"schema", "grocery"}, {"table", "users"}, {"values", json::array({1})}}},
    {"explainQuery",     {{"sql", "SELECT 1"}}},
  };
  int checked = 0;
  for (const auto& [tool, args] : calls) {
    json r = modern.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                              {"params", {{"name", tool}, {"arguments", args}}}});
    if (!r["result"].contains("structuredContent")) continue;  // an isError path
    const json& payload = r["result"]["structuredContent"];
    ASSERT_TRUE(schema.count(tool)) << tool;
    std::string why;
    EXPECT_TRUE(conforms(payload, schema[tool], why))
        << tool << " payload violates its declared outputSchema: " << why;
    checked++;
  }
  EXPECT_GE(checked, 30) << "too few tools actually exercised to prove anything";
}

namespace {

const char* kProtoVersion  = "io.modelcontextprotocol/protocolVersion";
const char* kProtoCaps     = "io.modelcontextprotocol/clientCapabilities";
const char* kProtoSrvInfo  = "io.modelcontextprotocol/serverInfo";

json modern_meta(const std::string& version = "2026-07-28") {
  return {{kProtoVersion, version}, {kProtoCaps, json::object()}};
}

}  // namespace

// --- 4.0.0 caching hints and pagination (revision 2026-07-28) ---

TEST_F(PostgresMCPServerTest, CacheableResultsCarryTheirHints) {
  // The spec says servers MUST include caching hints on every result with
  // resultType "complete" from these six operations. tools/list is ~91 kB, and
  // without a hint a client SHOULD treat it as immediately stale and re-fetch
  // it whenever it needs the list.
  const std::vector<std::pair<std::string, json>> cacheable = {
    {"server/discover",          json::object()},
    {"tools/list",               json::object()},
    {"prompts/list",             json::object()},
    {"resources/list",           json::object()},
    {"resources/templates/list", json::object()},
    {"resources/read",           {{"uri", "pglicht://default/server/extensions"}}},
  };
  for (const auto& [method, extra] : cacheable) {
    json params = extra;
    params["_meta"] = modern_meta();
    json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", method},
                            {"params", params}});
    ASSERT_TRUE(r.contains("result")) << method << " " << r.dump(2);
    const json& res = r["result"];
    ASSERT_EQ(res.value("resultType", ""), "complete") << method;
    ASSERT_TRUE(res.contains("ttlMs")) << method << " carries no ttlMs";
    EXPECT_TRUE(res["ttlMs"].is_number_integer()) << method;
    EXPECT_GE(res["ttlMs"].get<long long>(), 0) << method << ": ttlMs MUST be >= 0";
    ASSERT_TRUE(res.contains("cacheScope")) << method << " carries no cacheScope";
    const std::string scope = res["cacheScope"].get<std::string>();
    EXPECT_TRUE(scope == "public" || scope == "private") << method << ": " << scope;
  }
}

TEST_F(PostgresMCPServerTest, CacheScopeIsPrivateWhereTheResultIsNotShareable) {
  auto scope_of = [&](const std::string& method) {
    json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", method},
                            {"params", {{"_meta", modern_meta()}}}});
    return r["result"].value("cacheScope", "");
  };
  // tools/list varies by negotiated revision (annotations, title and
  // outputSchema are each gated) while the cache key is method plus params,
  // and it embeds the configured default connection name. resources/list
  // enumerates the operator's schemas. Neither may be served to another caller.
  EXPECT_EQ(scope_of("tools/list"), "private");
  EXPECT_EQ(scope_of("resources/list"), "private");
  // These are compiled in and identical for everyone.
  EXPECT_EQ(scope_of("prompts/list"), "public");
  EXPECT_EQ(scope_of("resources/templates/list"), "public");
  EXPECT_EQ(scope_of("server/discover"), "public");
}

TEST_F(PostgresMCPServerTest, LegacyResultsCarryNoCachingHints) {
  // The hints are defined by the same revision that defines resultType, so
  // they are gated the same way: a legacy result must not grow fields its era
  // never had.
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"},
                          {"params", json::object()}});
  EXPECT_FALSE(r["result"].contains("ttlMs"));
  EXPECT_FALSE(r["result"].contains("cacheScope"));
  EXPECT_FALSE(r["result"].contains("resultType"));
}

TEST_F(PostgresMCPServerTest, PaginationWalksEveryItemExactlyOnce) {
  json items = json::array();
  for (int i = 0; i < 250; i++) items.push_back({{"n", i}});

  std::vector<int> seen;
  json params = json::object();
  int pages = 0;
  for (;;) {
    json page = json::object();
    ASSERT_TRUE(PostgresMCPServer::call_paginate(items, params, "items", page)) << params.dump();
    pages++;
    for (const auto& e : page["items"]) seen.push_back(e["n"].get<int>());
    if (!page.contains("nextCursor")) break;
    params["cursor"] = page["nextCursor"];
    ASSERT_LE(pages, 10) << "pagination did not terminate";
  }
  EXPECT_GT(pages, 1) << "250 items should not fit in one page";
  ASSERT_EQ(seen.size(), 250u);
  for (int i = 0; i < 250; i++) EXPECT_EQ(seen[static_cast<size_t>(i)], i);
}

TEST_F(PostgresMCPServerTest, CursorsAreOpaqueAndStable) {
  json items = json::array();
  for (int i = 0; i < 250; i++) items.push_back(i);

  json first = json::object();
  ASSERT_TRUE(PostgresMCPServer::call_paginate(items, json::object(), "items", first));
  ASSERT_TRUE(first.contains("nextCursor"));
  const std::string cursor = first["nextCursor"].get<std::string>();
  // Opaque by contract: it must not read as a number a client could do
  // arithmetic on.
  EXPECT_TRUE(cursor.find_first_not_of("0123456789") != std::string::npos) << cursor;

  // Stable: the same request yields the same cursor.
  json again = json::object();
  ASSERT_TRUE(PostgresMCPServer::call_paginate(items, json::object(), "items", again));
  EXPECT_EQ(again["nextCursor"].get<std::string>(), cursor);
}

TEST_F(PostgresMCPServerTest, AnInvalidCursorIsInvalidParams) {
  // The last three decode to offsets this server would issue as something
  // else: bytes after the padding, a leading zero, padding left off.
  for (const char* bad : {"not-base64!!", "", "cGdsaWNodDo5OTk5OTk=",
                          "cGdsaWNodDoxMA==AAAA", "cGdsaWNodDowMQ==", "cGdsaWNodDoxMA"}) {
    json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"},
                            {"params", {{"_meta", modern_meta()}, {"cursor", bad}}}});
    ASSERT_TRUE(r.contains("error")) << "cursor '" << bad << "' was accepted";
    EXPECT_EQ(r["error"]["code"], -32602) << bad;
  }
  // An empty string is a valid *cursor value* per the spec -- a client must not
  // read it as end-of-results -- but it is not one this server ever issues, so
  // it is refused rather than silently treated as "start from the beginning".
}

TEST_F(PostgresMCPServerTest, NoCurrentListIsTruncatedForAClientThatIgnoresCursors) {
  // The page size is deliberately larger than anything this server lists
  // today, so a client that never sends a cursor still sees every tool. A
  // smaller page would silently hide 44 of the 56 tools from such a client.
  for (const char* method : {"tools/list", "prompts/list", "resources/templates/list",
                             "resources/list"}) {
    json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", method},
                            {"params", {{"_meta", modern_meta()}}}});
    EXPECT_FALSE(r["result"].contains("nextCursor"))
        << method << " paginates today, which would truncate a client that ignores it";
  }
  json tools = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"},
                              {"params", {{"_meta", modern_meta()}}}});
  EXPECT_EQ(tools["result"]["tools"].size(), srv->call_tools_list().size());
}

// --- 4.0.0 resources, prompts and completions ---

namespace {
json rpc1(PostgresMCPServer& s, const std::string& method, const json& params) {
  return s.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", method}, {"params", params}});
}
}  // namespace

// A request without an id. Every response was built from req["id"] on a
// const json, where operator[] on a missing key is undefined behaviour --
// nlohmann dereferences the map's end -- so such a request read freed memory.
// A request without an id is a notification, and a notification is never
// answered. A JSON-RPC fuzzer found the first form of this within two seconds,
// on an initialize carrying no id: the id was read from a key that was not
// there, which is undefined. From 4.5.2 to 4.7.0 such a request was executed
// and answered with a null id; now it is neither.
TEST_F(PostgresMCPServerTest, ARequestWithoutAnIdIsNotAnswered) {
  PostgresMCPServer own(test_url);
  for (const json& params : {json{{"protocolVersion", "2025-06-18"}, {"capabilities", json::object()},
                                  {"clientInfo", {{"name", "t"}, {"version", "0"}}}},
                             json::object()}) {
    for (const char* method : {"initialize", "tools/list", "no/such/method",
                               "notifications/initialized", "notifications/cancelled"}) {
      json r = own.call_rpc({{"jsonrpc", "2.0"}, {"method", method}, {"params", params}});
      EXPECT_TRUE(r.empty()) << method << ": " << r.dump().substr(0, 200);
    }
  }
  json call = own.call_rpc({{"jsonrpc", "2.0"}, {"method", "tools/call"},
                            {"params", {{"name", "listSchemas"}, {"arguments", json::object()}}}});
  EXPECT_TRUE(call.empty()) << call.dump().substr(0, 200);
  // Not executed either: an initialize without an id negotiates nothing, so
  // the tools/list after it is still the legacy one, without titles.
  own.call_rpc({{"jsonrpc", "2.0"}, {"method", "initialize"},
                {"params", {{"protocolVersion", "2025-06-18"}, {"capabilities", json::object()},
                            {"clientInfo", {{"name", "t"}, {"version", "0"}}}}}});
  json legacy = own.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"}});
  ASSERT_TRUE(legacy.contains("result")) << legacy.dump().substr(0, 200);
  EXPECT_FALSE(legacy["result"]["tools"][0].contains("title"));
  // A null id is an id: that request is answered.
  json null_id = own.call_rpc({{"jsonrpc", "2.0"}, {"id", nullptr}, {"method", "tools/list"}});
  EXPECT_TRUE(null_id.contains("result")) << null_id.dump().substr(0, 200);
  // An id of any JSON type is echoed as sent.
  json r = own.call_rpc({{"jsonrpc", "2.0"}, {"id", "abc"}, {"method", "tools/list"}});
  EXPECT_EQ(r.value("id", json()), "abc");
}

// An integer argument sent as a number no int can hold. Two tools read theirs
// with get<int>() unchecked -- statementStats' limit and explainQuery's
// timeout_ms -- and converting a double outside int's range is undefined
// behaviour; an hour of the JSON-RPC fuzzer found it. Every other tool takes
// the default for a non-integer, and now these do. The old code fails this
// under UBSan, in the sanitizer job.
TEST_F(PostgresMCPServerTest, AnIntegerArgumentTooLargeForAnIntIsNotConverted) {
  PostgresMCPServer own(test_url);
  for (const json& params : {
           json{{"name", "statementStats"}, {"arguments", {{"limit", 2.9e74}}}},
           json{{"name", "explainQuery"}, {"arguments", {{"sql", "SELECT 1"}, {"timeout_ms", 2.9e74}}}}}) {
    json r = own.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"}, {"params", params}});
    // Answered as a tool result, whatever it says: not a protocol error.
    ASSERT_TRUE(r.contains("result")) << r.dump().substr(0, 300);
  }
  // An integer that is one, but too large: clamped, never wrapped. 2^32 + 1
  // used to arrive as 1 -- as a pid, somebody else's backend.
  EXPECT_EQ(Args(json{{"pid", 4294967297LL}}).num("pid", 0), std::numeric_limits<int>::max());
  EXPECT_EQ(Args(json{{"pid", -4294967297LL}}).num("pid", 0), std::numeric_limits<int>::min());
  EXPECT_EQ(Args(json{{"limit", 7}}).num("limit", 20), 7);
  EXPECT_EQ(Args(json{{"limit", "7"}}).num("limit", 20), 20);
  EXPECT_EQ(Args(json{{"n", 18446744073709551615ULL}}).bignum("n", 0),
            std::numeric_limits<long long>::max());
}

TEST_F(PostgresMCPServerTest, CapabilitiesDeclareTheThreeNewSurfaces) {
  // A private server: initialize sets the negotiated revision for the rest of
  // that server's life, and the fixture's is shared by every test in the suite.
  PostgresMCPServer own(test_url);
  json init = rpc1(own, "initialize",
                   {{"protocolVersion", "2025-06-18"},
                    {"capabilities", json::object()},
                    {"clientInfo", {{"name", "t"}, {"version", "0"}}}});
  const json& caps = init["result"]["capabilities"];
  for (const char* c : {"tools", "resources", "prompts", "completions"})
    EXPECT_TRUE(caps.contains(c)) << c << " missing from initialize";

  // The stateless era advertises the same set, or a modern client would see a
  // smaller server than a legacy one.
  json disc = rpc1(own, "server/discover", json::object());
  const json& dcaps = disc["result"]["capabilities"];
  for (const char* c : {"tools", "resources", "prompts", "completions"})
    EXPECT_TRUE(dcaps.contains(c)) << c << " missing from server/discover";
}

TEST_F(PostgresMCPServerTest, ResourcesListIsBoundedAndDoesNotEnumerateTables) {
  json r = rpc1(*srv, "resources/list", json::object());
  const json& res = r["result"]["resources"];
  ASSERT_TRUE(res.is_array()) << r.dump(2);

  bool saw_schemas = false;
  for (const auto& e : res) {
    const std::string uri = e.value("uri", "");
    EXPECT_EQ(e.value("mimeType", ""), "application/json") << uri;
    if (uri.find("/schemas") != std::string::npos) saw_schemas = true;
    // Nothing per-object may be enumerated here. A 10k-table database would
    // otherwise produce a 10k-entry response on a call clients make eagerly,
    // and enumerating schemas costs a connection per configured connection --
    // which 4.0.0 did, and which is what made a registry of remote databases
    // slow to start.
    EXPECT_EQ(uri.find("/table/"), std::string::npos)
        << "resources/list enumerated a table: " << uri;
    EXPECT_EQ(uri.find("/schema/"), std::string::npos)
        << "resources/list enumerated a schema, which costs a connection: " << uri;
  }
  EXPECT_TRUE(saw_schemas) << "the schema list itself must still be addressable";
}

TEST_F(PostgresMCPServerTest, StartingUpOpensNoConnection) {
  // Constructing the server must do no network I/O. Connecting eagerly cost a
  // full round trip to a remote database before the client could do anything,
  // and it was fatal: an unreachable default aborted the constructor, so a
  // registry of twenty databases was unusable in its entirety because one of
  // them was behind a VPN that happened to be down.
  //
  // 192.0.2.0/24 is TEST-NET-1: reserved, and routed nowhere. If the
  // constructor tried to reach it this would block until the operating
  // system's connect timeout rather than returning at once.
  const auto t0 = std::chrono::steady_clock::now();
  EXPECT_NO_THROW({
    PostgresMCPServer unreachable("host=192.0.2.1 port=5432 dbname=x user=y");
  });
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  EXPECT_LT(ms, 2000) << "the constructor appears to have tried to connect";
}

TEST_F(PostgresMCPServerTest, ResourcesListDoesNotConnectEither) {
  // The same property for the call clients make eagerly at startup. One
  // unreachable connection in the registry must not delay or truncate it.
  const std::string ini =
      "[live]\nhost = " + std::string("127.0.0.1") + "\n"
      "[dead]\nhost = 192.0.2.1\nport = 5432\ndbname = x\nuser = y\n";
  (void)ini;  // built below through the fixture's own helper

  PostgresMCPServer two(pglicht::ConnectionRegistry::from_url(
      "host=192.0.2.1 port=5432 dbname=x user=y", "pg-licht-test"));
  const auto t0 = std::chrono::steady_clock::now();
  json r = rpc1(two, "resources/list", json::object());
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - t0).count();
  EXPECT_LT(ms, 2000) << "resources/list appears to have tried to connect";
  // And it still describes that connection, rather than dropping it.
  ASSERT_TRUE(r["result"]["resources"].is_array()) << r.dump(2);
  EXPECT_GE(r["result"]["resources"].size(), 4u);
}

TEST_F(PostgresMCPServerTest, ResourceTemplatesCoverWhatTheListDoesNot) {
  json r = rpc1(*srv, "resources/templates/list", json::object());
  const json& t = r["result"]["resourceTemplates"];
  ASSERT_TRUE(t.is_array());
  bool saw_table = false;
  for (const auto& e : t)
    if (e.value("uriTemplate", "") == "pglicht://{conn}/schema/{schema}/table/{table}")
      saw_table = true;
  EXPECT_TRUE(saw_table);
}

TEST_F(PostgresMCPServerTest, AResourceServesTheSamePayloadAsItsTool) {
  // Resources are the existing query methods behind a URI, not a second
  // implementation that can drift from the first.
  json r = rpc1(*srv, "resources/read",
                {{"uri", "pglicht://default/schema/grocery/table/users"}});
  ASSERT_TRUE(r["result"].contains("contents")) << r.dump(2);
  const json& c = r["result"]["contents"][0];
  EXPECT_EQ(c.value("mimeType", ""), "application/json");
  json body = json::parse(c["text"].get<std::string>());
  EXPECT_EQ(body, srv->call_table("grocery", "users"));
}

TEST_F(PostgresMCPServerTest, ResourcesCarryStructureAndNoReadings) {
  // The volatility principle, and the reason resources had to wait for the
  // statistics split: a document a client pins into context and re-reads later
  // must not carry a counter that moves under it.
  json r = rpc1(*srv, "resources/read",
                {{"uri", "pglicht://default/schema/grocery/table/users"}});
  json body = json::parse(r["result"]["contents"][0]["text"].get<std::string>());
  for (const char* f : {"n_dead_tup", "seq_scan", "idx_scan", "last_vacuum",
                        "rows", "size", "size_estimate"})
    EXPECT_FALSE(body.contains(f)) << f << " is a reading, and this is a document";
  EXPECT_TRUE(body.contains("columns"));
}

TEST_F(PostgresMCPServerTest, AnUnknownResourceFailsWithInvalidParams) {
  for (const char* uri : {"pglicht://default/nope",
                          "pglicht://default/schema/grocery/table",
                          "https://example.com/x"}) {
    json r = rpc1(*srv, "resources/read", {{"uri", uri}});
    ASSERT_TRUE(r.contains("error")) << uri << " " << r.dump(2);
    EXPECT_EQ(r["error"]["code"], -32602) << uri;
  }
}

TEST_F(PostgresMCPServerTest, AResourceNamingAnUnknownConnectionSaysWhichExist) {
  json r = rpc1(*srv, "resources/read", {{"uri", "pglicht://nosuchconn/schemas"}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  // The registry throws a message listing the configured names, so a typo is
  // answered rather than turned into a connect failure.
  EXPECT_NE(r["error"]["message"].get<std::string>().find("default"), std::string::npos)
      << r["error"].dump(2);
}

TEST_F(PostgresMCPServerTest, PromptsAreListedWithTheirArguments) {
  json r = rpc1(*srv, "prompts/list", json::object());
  const json& p = r["result"]["prompts"];
  ASSERT_TRUE(p.is_array());
  std::set<std::string> names;
  for (const auto& e : p) {
    names.insert(e.value("name", ""));
    EXPECT_FALSE(e.value("description", "").empty()) << e.value("name", "");
    EXPECT_TRUE(e["arguments"].is_array()) << e.value("name", "");
  }
  for (const char* n : {"diagnose-slow-query", "triage-lock-contention",
                        "bloat-and-vacuum-review", "buffer-cache-review",
                        "capacity-check", "replication-slot-review",
                        "plan-schema-change", "review-clustering", "explain-and-fix"})
    EXPECT_TRUE(names.count(n)) << n << " is missing";
}

TEST_F(PostgresMCPServerTest, PromptsSendTheModelToCheckPrivilegesFirst) {
  // Every prompt whose core tools are privilege-gated opens by checking. A
  // restricted role gets null statistics rather than an error, so a plan built
  // on tools that will not answer looks like it worked.
  for (const char* n : {"diagnose-slow-query", "triage-lock-contention",
                        "bloat-and-vacuum-review", "buffer-cache-review",
                        "replication-slot-review", "plan-schema-change",
                        "explain-and-fix"}) {
    json r = rpc1(*srv, "prompts/get", {{"name", n},
                                        {"arguments", {{"sql", "SELECT 1"},
                                                       {"change", "add a column"}}}});
    const std::string text = r["result"]["messages"][0]["content"]["text"].get<std::string>();
    EXPECT_NE(text.find("checkPrivileges"), std::string::npos) << n;
  }
}

// The clustering review rests on readings, and each one has to be named: a
// prompt that recommends CLUSTER without the cost of the scatter, the rate of
// decay or the lock is the recipe this server's prompts exist to avoid.
TEST_F(PostgresMCPServerTest, TheClusteringPromptMeasuresBeforeItRecommends) {
  json r = rpc1(*srv, "prompts/get", {{"name", "review-clustering"},
                                      {"arguments", {{"schema", "shop"}, {"table", "orders"}}}});
  const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  EXPECT_NE(t.find("shop.orders"), std::string::npos);
  for (const char* reading : {"checkPrivileges", "tableStats", "physical_order_correlation",
                              "predicateStats", "rowScatter", "scatter_ratio", "n_tup_hot_upd",
                              "n_tup_newpage_upd", "tableBloat",
                              "tableDetails", "tableSize", "ACCESS EXCLUSIVE",
                              "plan-schema-change"})
    EXPECT_NE(t.find(reading), std::string::npos) << reading << " missing from the clustering review";
  // Through 4.7.1 the decay was estimated from updates that are not HOT. One
  // that changes an indexed column and still fits stays on its page.
  EXPECT_EQ(t.find("an update that is not HOT moves the row"), std::string::npos);
  EXPECT_NE(t.find("upper bound"), std::string::npos);
  // And every tool it names exists, with the field it tells the reader to read.
  json tools = rpc1(*srv, "tools/list", json::object());
  std::set<std::string> names;
  for (const auto& tl : tools["result"]["tools"]) names.insert(tl["name"].get<std::string>());
  for (const char* tool : {"tableStats", "predicateStats", "statementStats", "rowScatter",
                           "tableBloat", "tableDetails", "tableSize", "checkPrivileges",
                           "diskUsage"})
    EXPECT_TRUE(names.count(tool)) << tool;
  // Both arguments are required: there is no table to review without them.
  json missing = rpc1(*srv, "prompts/get", {{"name", "review-clustering"},
                                            {"arguments", {{"schema", "shop"}}}});
  EXPECT_TRUE(missing.contains("error")) << missing.dump().substr(0, 300);
}

TEST_F(PostgresMCPServerTest, TheSlowQueryPromptBranchesIntoBloatAndVacuum) {
  // The richest path: a slow statement can end in a plan fix, a vacuum change,
  // an index, or a schema change, and the prompt has to name all four routes.
  json r = rpc1(*srv, "prompts/get", {{"name", "diagnose-slow-query"}});
  const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  for (const char* tool : {"statementStats", "explainQuery", "tableStats",
                           "tableBloat", "indexBloat", "duplicateIndexes",
                           "bloat-and-vacuum-review", "plan-schema-change"})
    EXPECT_NE(t.find(tool), std::string::npos) << tool << " missing from the slow-query path";
}

TEST_F(PostgresMCPServerTest, TheDiagnosticPromptsChooseBetweenARewriteAndDDL) {
  // Both prompts can end in four different kinds of fix, and which one it is
  // has to be a decision rather than a default. Ending at "propose the fix as
  // DDL" reaches for an index when an ANALYZE or a rewrite would have done --
  // and an index is a write cost paid forever to buy one read pattern.
  for (const char* n : {"diagnose-slow-query", "explain-and-fix"}) {
    json r = rpc1(*srv, "prompts/get",
                  {{"name", n}, {"arguments", {{"sql", "SELECT 1"}}}});
    const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
    // The four kinds, and the instruction to pick one deliberately.
    for (const char* k : {"the fix is a rewrite", "the fix is statistics",
                          "the fix is configuration", "only then is the fix DDL",
                          "Prefer them in that order"})
      EXPECT_NE(t.find(k), std::string::npos) << n << " missing: " << k;
    // The cost argument is what makes the ordering more than a preference.
    EXPECT_NE(t.find("every INSERT and UPDATE"), std::string::npos) << n;
    EXPECT_NE(t.find("why the cheaper options were rejected"), std::string::npos) << n;

    // The asymmetry this server can actually exploit: a rewrite is checkable
    // here, an index is not.
    EXPECT_NE(t.find("call explainQuery on the rewritten statement"), std::string::npos) << n;
    // With hypopg an index is checkable too, and the prompt must say so and
    // say how to find out whether it is available.
    EXPECT_NE(t.find("evaluateIndex"), std::string::npos) << n;
    EXPECT_NE(t.find("checkPrivileges says whether hypopg is there"), std::string::npos) << n;
    EXPECT_NE(t.find("an index is a prediction"), std::string::npos) << n;
    EXPECT_NE(t.find("plan-schema-change"), std::string::npos)
        << n << " must hand index creation to the prompt that measures the table";
  }
}

TEST_F(PostgresMCPServerTest, TheSlotPromptLeadsWithWhatASlotHoldsBack) {
  json r = rpc1(*srv, "prompts/get", {{"name", "replication-slot-review"}});
  const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  // The two consequences that get misdiagnosed as something else.
  EXPECT_NE(t.find("xmin horizon"), std::string::npos);
  EXPECT_NE(t.find("wal_status"), std::string::npos);
  // Dropping a slot is irreversible for its consumer; the prompt must say so.
  EXPECT_NE(t.find("irreversible"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, TheSchemaChangePromptRequiresTheChangeAndStatesTheLocks) {
  json missing = rpc1(*srv, "prompts/get", {{"name", "plan-schema-change"},
                                            {"arguments", json::object()}});
  ASSERT_TRUE(missing.contains("error")) << missing.dump(2);
  EXPECT_EQ(missing["error"]["code"], -32602);

  json r = rpc1(*srv, "prompts/get",
                {{"name", "plan-schema-change"},
                 {"arguments", {{"change", "add a NOT NULL enum column"},
                                {"schema", "shop"}, {"table", "orders"}}}});
  const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  EXPECT_NE(t.find("add a NOT NULL enum column"), std::string::npos);
  EXPECT_NE(t.find("shop.orders"), std::string::npos);

  // It must send the model to measure, because the readings are the only thing
  // the model cannot already know.
  for (const char* k : {"checkPrivileges", "tableStats", "tableSize",
                        "tableDetails", "currentActivity", "currentLocks",
                        "most_common_vals", "oldest running transaction",
                        "replicationSlots"})
    EXPECT_NE(t.find(k), std::string::npos) << k << " missing from the measurement step";

  // A statement naming one table routinely locks several, and the unnamed one
  // is often the busier: a foreign key locks what it references, a partitioned
  // table means every partition. Measuring only the target misses the lock
  // that actually hurts.
  for (const char* k : {"every object the change touches", "not only the one named",
                        "the table it references", "every partition"})
    EXPECT_NE(t.find(k), std::string::npos) << k << " missing; the prompt measures one object only";

  // ...and it must ask for a classification and a threshold rather than an
  // answer, so the reasoning is checkable against a different table.
  for (const char* k : {"metadata only", "full rewrite", "would flip",
                        "irreversible", "read-only"})
    EXPECT_NE(t.find(k), std::string::npos) << k << " missing";
}

TEST_F(PostgresMCPServerTest, TheSchemaChangePromptTeachesAMethodNotARecipe) {
  // The point of the prompt is the readings, not the DDL. A model already
  // knows what CREATE INDEX CONCURRENTLY is; what it cannot know is this
  // table's size, its indexes and what is holding a lock right now. Baking the
  // recipe in also makes the prompt wrong at one end of the scale -- always
  // reaching for the safest-at-scale option is machinery nobody needs on an
  // empty table -- and version-specific rules go stale silently.
  json r = rpc1(*srv, "prompts/get",
                {{"name", "plan-schema-change"}, {"arguments", {{"change", "add an index"}}}});
  const std::string t = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  for (const char* recipe : {"CONCURRENTLY", "NOT VALID", "VALIDATE CONSTRAINT",
                             "ALTER COLUMN TYPE", "PostgreSQL 11"})
    EXPECT_EQ(t.find(recipe), std::string::npos)
        << recipe << " is a prescribed recipe; this prompt must derive from measurements";
  // The principle itself has to be stated, or nothing stops it drifting back.
  EXPECT_NE(t.find("Do not answer from a recipe"), std::string::npos);
  EXPECT_NE(t.find("billion"), std::string::npos) << "the scale contrast is the argument";
  EXPECT_NE(t.find("Partitioning"), std::string::npos) << "the extreme case is the clearest one";
}

TEST_F(PostgresMCPServerTest, APromptSubstitutesItsArguments) {
  json r = rpc1(*srv, "prompts/get",
                {{"name", "bloat-and-vacuum-review"}, {"arguments", {{"schema", "grocery"}}}});
  ASSERT_TRUE(r["result"].contains("messages")) << r.dump(2);
  const std::string text =
      r["result"]["messages"][0]["content"]["text"].get<std::string>();
  EXPECT_NE(text.find("grocery"), std::string::npos);
  // The template exists to encode an order of investigation, so it must name
  // the step that is most often skipped.
  EXPECT_NE(text.find("replicationSlots"), std::string::npos)
      << "the bloat prompt must send the model to check the slot first";
}

// After crash recovery every table reads as never vacuumed. The review that
// tells a neglected table from a busy one by those fields has to be told there
// is a third way to get that picture, and where the server says so.
TEST_F(PostgresMCPServerTest, TheBloatPromptKnowsLostStatisticsFromNeglect) {
  json r = rpc1(*srv, "prompts/get", {{"name", "bloat-and-vacuum-review"}});
  const std::string text = r["result"]["messages"][0]["content"]["text"].get<std::string>();
  EXPECT_NE(text.find("cumulative_statistics_missing"), std::string::npos);
  const size_t lost = text.find("counters_since_source");
  ASSERT_NE(lost, std::string::npos);
  EXPECT_NE(text.find("Crash recovery"), std::string::npos);
  EXPECT_NE(text.find("replica"), std::string::npos);
  // In the step that ranks tables, before the slots and the measuring.
  EXPECT_LT(lost, text.find("2. Call replicationSlots"));
}

// Every size PostgreSQL reports is in logical bytes, and on a filesystem that
// compresses it is not what the volume holds. Nothing a caller reads may call
// a size "on disk": not a description, not an output schema, not a prompt.
TEST_F(PostgresMCPServerTest, NoSizeIsCalledOnDisk) {
  const auto offends = [](const json& j) {
    std::string s = j.dump();
    std::transform(s.begin(), s.end(), s.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    return s.find("on disk") != std::string::npos || s.find("on-disk") != std::string::npos;
  };

  json tools = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"},
                              {"params", {{"_meta", modern_meta()}}}});
  ASSERT_TRUE(tools["result"].contains("tools")) << tools.dump(2);
  ASSERT_GT(tools["result"]["tools"].size(), 70u);
  for (const auto& t : tools["result"]["tools"]) {
    ASSERT_TRUE(t.contains("outputSchema")) << t["name"];
    EXPECT_FALSE(offends(t)) << t["name"] << " calls something \"on disk\"";
  }

  json prompts = rpc1(*srv, "prompts/list", json::object());
  ASSERT_TRUE(prompts["result"].contains("prompts")) << prompts.dump(2);
  ASSERT_GE(prompts["result"]["prompts"].size(), 13u);
  for (const auto& p : prompts["result"]["prompts"]) {
    json args = json::object();
    if (p.contains("arguments"))
      for (const auto& a : p["arguments"]) args[a["name"].get<std::string>()] = "x";
    json r = rpc1(*srv, "prompts/get", {{"name", p["name"]}, {"arguments", args}});
    ASSERT_TRUE(r["result"].contains("messages")) << p["name"] << " " << r.dump(2);
    EXPECT_FALSE(offends(r["result"]["messages"])) << p["name"] << " calls something \"on disk\"";
  }
}

TEST_F(PostgresMCPServerTest, APromptFallsBackWhenAnOptionalArgumentIsOmitted) {
  json r = rpc1(*srv, "prompts/get", {{"name", "bloat-and-vacuum-review"}});
  ASSERT_TRUE(r["result"].contains("messages")) << r.dump(2);
  EXPECT_NE(r["result"]["messages"][0]["content"]["text"].get<std::string>().find("public"),
            std::string::npos);
}

TEST_F(PostgresMCPServerTest, APromptMissingARequiredArgumentIsRefused) {
  json r = rpc1(*srv, "prompts/get", {{"name", "explain-and-fix"}, {"arguments", json::object()}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("sql"), std::string::npos);

  json unknown = rpc1(*srv, "prompts/get", {{"name", "no-such-prompt"}});
  ASSERT_TRUE(unknown.contains("error"));
  EXPECT_EQ(unknown["error"]["code"], -32602);
}

TEST_F(PostgresMCPServerTest, CompletionOffersConnectionsAndSchemas) {
  json r = rpc1(*srv, "completion/complete",
                {{"ref", {{"type", "ref/resource"}, {"uri", "pglicht://{conn}/schemas"}}},
                 {"argument", {{"name", "conn"}, {"value", ""}}}});
  const json& c = r["result"]["completion"];
  ASSERT_TRUE(c["values"].is_array()) << r.dump(2);
  EXPECT_EQ(c["values"][0], "default");
  EXPECT_FALSE(c["hasMore"].get<bool>());

  json sch = rpc1(*srv, "completion/complete",
                  {{"ref", {{"type", "ref/resource"}, {"uri", "pglicht://{conn}/schema/{schema}"}}},
                   {"argument", {{"name", "schema"}, {"value", "groc"}}}});
  bool saw = false;
  for (const auto& v : sch["result"]["completion"]["values"])
    if (v == "grocery") saw = true;
  EXPECT_TRUE(saw) << sch.dump(2);
}

TEST_F(PostgresMCPServerTest, CompletionNeverFailsTheSession) {
  // A completion is a convenience. An argument it knows nothing about, or a
  // catalog it cannot read, returns an empty list rather than an error.
  json r = rpc1(*srv, "completion/complete",
                {{"ref", {{"type", "ref/prompt"}, {"name", "capacity-check"}}},
                 {"argument", {{"name", "something_unknown"}, {"value", "x"}}}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_TRUE(r["result"]["completion"]["values"].is_array());
  EXPECT_EQ(r["result"]["completion"]["values"].size(), 0u);
}

TEST_F(PostgresMCPServerTest, TitlesAppearOnlyFromTheRevisionThatDefinedThem) {
  json tools = srv->call_tools_list("2025-06-18");
  bool checked = false;
  for (const auto& t : tools) {
    ASSERT_TRUE(t.contains("title")) << t.value("name", "");
    if (t.value("name", "") == "bufferCacheSummary") {
      EXPECT_EQ(t["title"], "Buffer cache summary");
      checked = true;
    }
    // A run of capitals stays one: through 4.7.0 this was "Table iOStats".
    if (t.value("name", "") == "tableIOStats") {
      EXPECT_EQ(t["title"], "Table IO stats");
    }
  }
  EXPECT_TRUE(checked);
}

TEST_F(PostgresMCPServerTest, InstanceWideToolsSayThatTheyAre) {
  json tools = srv->call_tools_list();
  std::map<std::string, std::string> d;
  for (const auto& t : tools) d[t.value("name", "")] = t.value("description", "");

  // pg_stat_activity and pg_stat_statements report the whole instance from any
  // one database, so a sweep across databases repeats one answer.
  for (const char* n : {"currentActivity", "currentLocks", "statementStats",
                        "bufferCacheSummary", "serverSettings"})
    EXPECT_NE(d[n].find("instance-wide"), std::string::npos) << n;

  // ...while the per-database catalogs must not claim to be.
  for (const char* n : {"listTables", "tableBloat", "listFunctions"})
    EXPECT_EQ(d[n].find("instance-wide"), std::string::npos) << n;
}

TEST_F(PostgresMCPServerTest, IndexToolsSayTheirScanCountsArePerServer) {
  // The reason this matters: an index dead on the primary may be carrying a
  // replica's whole reporting workload, and only idx_scan on that replica
  // shows it. duplicateIndexes and indexBloat both report idx_scan.
  json tools = srv->call_tools_list();
  std::map<std::string, std::string> d;
  for (const auto& t : tools) d[t.value("name", "")] = t.value("description", "");
  for (const char* n : {"duplicateIndexes", "indexBloat", "tableIOStats"})
    EXPECT_NE(d[n].find("each server's own"), std::string::npos) << n;
  // Bloat of a table is physical and replicated verbatim.
  EXPECT_NE(d["tableBloat"].find("byte-identical here"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, InitializeHonoursTheRequestedProtocolVersion) {
  // 3.1.1 ignored it and always replied 2024-11-05.
  EXPECT_EQ(srv->call_initialize_version("2025-06-18"), "2025-06-18");
  EXPECT_EQ(srv->call_initialize_version("2024-11-05"), "2024-11-05");
  // An unknown or absent version falls back to the revision this server has
  // always spoken rather than echoing something untested.
  EXPECT_EQ(srv->call_initialize_version("2099-01-01"), "2024-11-05");
  EXPECT_EQ(srv->call_initialize_version(""), "2024-11-05");
}

// --- buffer cache ---

TEST_F(PostgresMCPServerTest, BufferCacheSummaryReportsTotalsAndTheUsageHistogram) {
  json r = srv->call_buffer_cache_summary();

  // pg_buffercache 1.4 shipped with PostgreSQL 16, so on 14 and 15 the summary
  // functions genuinely do not exist. Assert the gate says so honestly rather
  // than skipping: pointing the operator at ALTER EXTENSION on a server with no
  // 1.4 to update to would send them in a circle.
  if (r.contains("error")) {
    const std::string e = r["error"].get<std::string>();
    ASSERT_NE(e.find("pg_buffercache_summary()"), std::string::npos) << r.dump(2);
    EXPECT_NE(e.find("PostgreSQL 16"), std::string::npos) << r.dump(2);
    EXPECT_NE(r["hint"].get<std::string>().find("bufferCacheContents"),
              std::string::npos) << r.dump(2);
    GTEST_SKIP() << "pg_buffercache predates 1.4 on this server: " << e;
  }

  // shared_buffers is the denominator for everything else here, so the used,
  // unused and total figures have to agree or none of the ratios mean anything.
  ASSERT_TRUE(r.contains("shared_buffers_blocks")) << r.dump(2);
  const long long total = r["shared_buffers_blocks"].get<long long>();
  const long long used = r["buffers_used"].get<long long>();
  const long long unused = r["buffers_unused"].get<long long>();
  EXPECT_GT(total, 0);
  EXPECT_EQ(used + unused, total);
  EXPECT_EQ(r["shared_buffers_bytes"].get<long long>(),
            total * r["block_size_bytes"].get<long long>());

  // The histogram is the reason this tool exists: a hit ratio cannot tell a
  // stable working set from clock-sweep churn, and the usage counts can.
  ASSERT_TRUE(r["usage_counts"].is_array()) << r.dump(2);
  ASSERT_FALSE(r["usage_counts"].empty());
  long long histogram_total = 0;
  int previous = -1;
  for (const auto& b : r["usage_counts"]) {
    EXPECT_GT(b["usage_count"].get<int>(), previous) << "not ordered";
    previous = b["usage_count"].get<int>();
    histogram_total += b["buffers"].get<long long>();
  }
  EXPECT_EQ(histogram_total, total) << "histogram must account for every buffer";
}

TEST_F(PostgresMCPServerTest, BufferCacheContentsRanksRelationsAndResolvesMappedCatalogs) {
  // A mapped catalog has relfilenode = 0 in pg_class, so joining the view on
  // oid instead of pg_relation_filenode(oid) silently drops every one of them
  // -- and they are among the most heavily cached relations in any database.
  // Ask the catalog which relations are mapped rather than hardcoding names.
  std::set<std::string> mapped;
  {
    pqxx::connection c(test_url);
    pqxx::work t(c);
    for (const auto& row : t.exec("SELECT relname FROM pg_class WHERE relfilenode = 0"))
      mapped.insert(row[0].as<std::string>());
  }
  ASSERT_FALSE(mapped.empty()) << "no mapped relations: the premise is wrong";

  json r = srv->call_buffer_cache_contents(200);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  ASSERT_TRUE(r["relations"].is_array()) << r.dump(2);
  ASSERT_FALSE(r["relations"].empty());

  long long previous = -1;
  bool saw_mapped = false;
  for (const auto& row : r["relations"]) {
    // Ranked by buffers held, descending.
    const long long buffers = row["buffers"].get<long long>();
    if (previous >= 0) { EXPECT_LE(buffers, previous); }
    previous = buffers;

    // An unresolved row would mean the join dropped a relation rather than
    // naming it, which is the failure this tool must never produce silently.
    const std::string relation = row["relation"].get<std::string>();
    EXPECT_FALSE(relation.empty()) << row.dump(2);
    EXPECT_FALSE(row["schema"].get<std::string>().empty()) << row.dump(2);

    const std::string fork = row["fork"].get<std::string>();
    EXPECT_TRUE(fork == "main" || fork == "fsm" || fork == "vm" || fork == "init")
      << "unexpected fork: " << fork;

    if (mapped.count(relation)) saw_mapped = true;
  }
  EXPECT_TRUE(saw_mapped)
    << "no mapped catalog resolved; the relfilenode join is wrong: " << r.dump(2);
}

TEST_F(PostgresMCPServerTest, BufferCacheContentsStillMeasuresTheForksItReturns) {
  // 3.2.1 moved pg_relation_size() below the limit, so it is called for the
  // rows returned instead of once per cached relation. The measurement must
  // still be there: dropping it would turn a cost fix into a payload change.
  json r = srv->call_buffer_cache_contents(5);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  ASSERT_FALSE(r["relations"].empty()) << r.dump(2);

  bool measured = false;
  for (const auto& row : r["relations"]) {
    ASSERT_TRUE(row.contains("fork_bytes")) << row.dump(2);
    ASSERT_TRUE(row.contains("cached_bytes")) << row.dump(2);
    ASSERT_TRUE(row.contains("percent_of_shared_buffers")) << row.dump(2);
    if (!row["fork_bytes"].is_null() && row["fork_bytes"].get<long long>() > 0) {
      measured = true;
      // A fork that holds buffers has a size, and the ratio derived from it.
      EXPECT_FALSE(row["percent_of_fork_cached"].is_null()) << row.dump(2);
    }
  }
  EXPECT_TRUE(measured) << "no fork was measured at all: " << r.dump(2);
}

TEST_F(PostgresMCPServerTest, BufferCacheContentsResolvesSharedCatalogs) {
  // reldatabase 0 is the shared catalogs. Filtering them out along with other
  // databases' buffers would drop pg_database and pg_authid entirely.
  { pqxx::connection c(test_url); pqxx::work t(c);
    t.exec("SELECT count(*) FROM pg_database"); }

  json r = srv->call_buffer_cache_contents(200);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  bool saw_shared = false;
  for (const auto& row : r["relations"]) {
    if (row["relation"] == "pg_database") saw_shared = true;
  }
  EXPECT_TRUE(saw_shared) << "shared catalogs must survive the reldatabase filter";
}

TEST_F(PostgresMCPServerTest, BufferCacheContentsCapsAndDefaultsTheLimit) {
  EXPECT_EQ(srv->call_buffer_cache_contents(5)["limit"].get<int>(), 5);
  EXPECT_EQ(srv->call_buffer_cache_contents(0)["limit"].get<int>(), 20);
  EXPECT_EQ(srv->call_buffer_cache_contents(-1)["limit"].get<int>(), 20);
  EXPECT_EQ(srv->call_buffer_cache_contents(100000)["limit"].get<int>(), 200);
  EXPECT_LE(srv->call_buffer_cache_contents(3)["relations"].size(), 3u);
}

TEST_F(PostgresMCPServerTest, BufferCacheToolsNameTheExtensionWhenItIsAbsent) {
  // A database without the extension must produce the CREATE EXTENSION hint,
  // not an empty result. This is also the extension_schema() miss path: the
  // lookup returns nothing rather than resolving to public.
  const std::string other = test_dbname + "_nobc";
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("CREATE DATABASE \"" + other + "\"");
  }
  const std::string other_url = std::regex_replace(
      test_url, std::regex(R"(\bdbname\s*=\s*\S+)"), "dbname=" + other);
  {
    PostgresMCPServer bare{other_url};
    for (const json& r : {bare.call_buffer_cache_summary(),
                          bare.call_buffer_cache_contents(10)}) {
      ASSERT_TRUE(r.contains("error")) << r.dump(2);
      EXPECT_NE(r["error"].get<std::string>().find("pg_buffercache is not installed"),
                std::string::npos);
      EXPECT_NE(r["hint"].get<std::string>().find("CREATE EXTENSION pg_buffercache"),
                std::string::npos);
    }
  }
  pqxx::nontransaction n(*admin_conn);
  n.exec("DROP DATABASE \"" + other + "\" WITH (FORCE)");
}

TEST_F(PostgresMCPServerTest, EverySessionEndsInRollbackAndLeavesNothing) {
  // Everything here is read-only, so there is nothing a commit could preserve,
  // and ending in ROLLBACK makes "the server is as you found it" provable
  // rather than incidental. Asserted through a temporary table, which is the
  // one thing a committed transaction would leave visible to the next
  // connection.
  pqxx::connection probe(test_url);
  {
    pqxx::work w(probe);
    w.exec("CREATE TABLE grocery.rollback_probe (x int)");
    w.commit();
  }
  const size_t before = srv->call_tables("grocery").size();
  // Exercise a spread of tools, including the ones that set transaction-scoped
  // state of their own.
  srv->call_table("grocery", "users");
  srv->call_table_stats("grocery", "users");
  srv->call_explain_query("", "SELECT 1", json::array(), false, 0);
  srv->call_check_privileges();
  EXPECT_EQ(srv->call_tables("grocery").size(), before);

  pqxx::work w(probe);
  // Still exactly one row in pg_class for it: nothing this server did created
  // or dropped anything.
  EXPECT_EQ(w.exec("SELECT count(*) FROM pg_class WHERE relname = 'rollback_probe'")[0][0]
              .as<int>(), 1);
  w.exec("DROP TABLE grocery.rollback_probe");
  w.commit();
}

// --- connection reuse and the reaper ---

TEST_F(PostgresMCPServerTest, ConnectionsAreReusedAcrossCalls) {
  // Against a local socket this is invisible; against a remote database the
  // connect, TLS handshake and authentication were the majority of what a call
  // spent, repeated for the next call to the same database milliseconds later.
  pqxx::connection watch(test_url);
  auto backends = [&] {
    pqxx::nontransaction n(watch);
    return n.exec("SELECT count(*) FROM pg_stat_activity"
                  " WHERE application_name LIKE 'pg-licht%'"
                  "   AND pid <> pg_backend_pid()")[0][0].as<int>();
  };
  srv->call_schemas();
  const int after_first = backends();
  for (int i = 0; i < 5; i++) srv->call_schemas();
  EXPECT_EQ(backends(), after_first)
      << "a sixth call opened a new backend; the connection was not reused";
  EXPECT_GE(after_first, 1) << "the connection should still be held between calls";
}

TEST_F(PostgresMCPServerTest, TheReaperClosesAnIdleConnection) {
  // The cache holds only idle connections, so the reaper can never see one
  // that is in use. reap_now() is the test hook for the TTL having elapsed --
  // waiting 60 s in a unit test would be its own kind of bug.
  ConnectionCache cache{std::chrono::seconds{60}};
  pglicht::ConnConfig cfg;
  cfg.name = "t";
  cfg.conninfo = test_url;
  {
    Session s{cfg, std::nullopt, &cache, "t"};
    s.txn().exec("SELECT 1");
    EXPECT_EQ(cache.idle_count(), 0u) << "a connection in use must not be in the cache";
  }
  EXPECT_EQ(cache.idle_count(), 1u) << "released connections are cached";
  cache.reap_now();
  EXPECT_EQ(cache.idle_count(), 0u);
}

TEST_F(PostgresMCPServerTest, CheckRoleAccessSeparatesTheGatesThatLookAlike) {
  // The cases this tool exists for all look identical from a grants map: a
  // grant that is real but unreachable, a table-level no that is a per-column
  // yes, and a complete set of grants that returns no rows because RLS is on.
  pqxx::connection c(test_url);
  const std::string sfx = std::to_string(getpid());
  const std::string reach = "cra_reach_" + sfx, part = "cra_part_" + sfx;
  {
    pqxx::nontransaction n(c);
    n.exec("CREATE ROLE " + reach + " NOLOGIN");
    n.exec("CREATE ROLE " + part + " NOLOGIN");
    // Its own schema, because the fixture grants USAGE on grocery to PUBLIC and
    // the whole point of the first case is a schema the role cannot enter.
    n.exec("CREATE SCHEMA cra_s");
    n.exec("CREATE TABLE cra_s.cra (id int, note text)");
    // reach: granted the table, never granted the schema.
    n.exec("GRANT SELECT ON cra_s.cra TO " + reach);
    // part: no table grant at all, only two columns.
    n.exec("GRANT USAGE ON SCHEMA cra_s TO " + part);
    n.exec("GRANT SELECT (id, note) ON cra_s.cra TO " + part);
    n.exec("ALTER TABLE cra_s.cra ENABLE ROW LEVEL SECURITY");
  }

  json r = srv->call_check_role_access(reach, "cra_s", "cra");
  EXPECT_EQ(r["privileges"]["SELECT"], true);
  EXPECT_EQ(r["schema_access"]["usage"], false)
      << "the gate that is missed most often has to be reported on its own: "
      << r.dump(2);

  json p2 = srv->call_check_role_access(part, "cra_s", "cra");
  EXPECT_EQ(p2["privileges"]["SELECT"], false);
  ASSERT_TRUE(p2["columns"].contains("SELECT")) << p2.dump(2);
  EXPECT_EQ(p2["columns"]["SELECT"].size(), 2u)
      << "a table-level no that is a per-column yes must not read as a flat no";

  // RLS is enabled with no policy at all, which denies everything -- and
  // has_table_privilege knows nothing about it, which is exactly why the block
  // is returned separately rather than folded into the verdict.
  EXPECT_EQ(p2["row_level_security"]["enabled"], true);
  EXPECT_EQ(p2["row_level_security"]["applies_to_role"], true);
  EXPECT_TRUE(p2["row_level_security"]["policies"].empty()) << p2.dump(2);

  // The owner is exempt unless FORCE, which is why testing as the owner proves
  // nothing about anybody else.
  json owner = srv->call_check_role_access(
      admin_conn->username(), "cra_s", "cra");
  EXPECT_EQ(owner["object"]["is_owner"], true) << owner.dump(2);
  EXPECT_EQ(owner["row_level_security"]["applies_to_role"], false)
      << "owner is exempt while forced is false: " << owner.dump(2);

  // Neither a missing role nor a missing object is an error: both are answers.
  json ghost = srv->call_check_role_access("cra_no_such_role", "cra_s", "cra");
  EXPECT_EQ(ghost["role"]["exists"], false);
  EXPECT_TRUE(ghost.contains("note"));
  json nothing = srv->call_check_role_access(part, "cra_s", "cra_no_such_table");
  EXPECT_TRUE(nothing.contains("note")) << nothing.dump(2);

  {
    pqxx::nontransaction n(c);
    n.exec("DROP SCHEMA cra_s CASCADE");
    n.exec("DROP ROLE " + reach);
    n.exec("DROP ROLE " + part);
  }
}

TEST_F(PostgresMCPServerTest, ColumnHistogramIsTheDetailTableStatsSummarises) {
  // Two tools rather than a flag, per locked decision 3: tableStats carries
  // three points for every column, this carries the whole distribution for one.
  // The test that matters is that they agree -- a summary that disagrees with
  // its detail is worse than either alone.
  pqxx::connection c(test_url);
  {
    pqxx::work w(c);
    w.exec("CREATE TABLE grocery.ch (id int, flag bool)");
    w.exec("INSERT INTO grocery.ch SELECT g, g % 2 = 0 FROM generate_series(1, 4000) g");
    w.commit();
  }
  { pqxx::nontransaction n(c); n.exec("ANALYZE grocery.ch"); }

  json h;
  for (int i = 0; i < 40; i++) {
    h = srv->call_column_histogram("grocery", "ch", "id");
    if (!h["histogram_bounds"].is_null()) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  ASSERT_FALSE(h["histogram_bounds"].is_null()) << h.dump(2);
  ASSERT_TRUE(h["histogram_bounds"].is_array());
  EXPECT_GT(h["histogram_bounds"].size(), 3u)
      << "the point of this tool is the whole array, not the three tableStats has";
  EXPECT_EQ(h["histogram_buckets"].get<int>(),
            static_cast<int>(h["histogram_bounds"].size()) - 1)
      << "n bounds delimit n-1 equal-frequency buckets";
  EXPECT_TRUE(h["statistics_target"].contains("effective"));

  // The summary must be a selection from this exact array, not a second
  // computation that could drift from it.
  json t = srv->call_table_stats("grocery", "ch");
  const auto& three = t["columns"]["id"]["histogram_bounds"];
  ASSERT_FALSE(three.is_null()) << t.dump(2);
  const auto& full = h["histogram_bounds"];
  EXPECT_EQ(three["low"], full.front());
  EXPECT_EQ(three["high"], full.back());
  EXPECT_EQ(three["count"].get<size_t>(), full.size());

  // A boolean has too few distinct values to leave anything over once the
  // common ones are taken, so it has no histogram at all -- and the tool has to
  // say why rather than returning a bare null.
  json flag = srv->call_column_histogram("grocery", "ch", "flag");
  EXPECT_TRUE(flag["histogram_bounds"].is_null()) << flag.dump(2);
  EXPECT_EQ(flag["histogram_buckets"], 0);
  ASSERT_TRUE(flag.contains("note")) << flag.dump(2);
  EXPECT_NE(flag["note"].get<std::string>().find("most_common_vals"), std::string::npos);

  json bad = srv->call_column_histogram("grocery", "ch", "no_such_column");
  EXPECT_TRUE(bad.contains("error")) << bad.dump(2);
  EXPECT_TRUE(bad.contains("hint"));

  { pqxx::work w(c); w.exec("DROP TABLE grocery.ch"); w.commit(); }
}

TEST_F(PostgresMCPServerTest, TableStatsOffersRealValuesToRePlanWith) {
  // The point of histogram_bounds here is not to describe the distribution but
  // to hand back values that actually occur in the column, so a statement can
  // be re-planned with a real extreme instead of an invented constant that may
  // match nothing.
  pqxx::connection c(test_url);
  {
    pqxx::work w(c);
    w.exec("CREATE TABLE grocery.hist (id int, label text)");
    // Skewed on purpose: one value dominates, and the rest spread out, so the
    // column gets both an MCV list and a histogram.
    w.exec("INSERT INTO grocery.hist "
           "SELECT CASE WHEN g % 2 = 0 THEN 7 ELSE g END, 'x' FROM generate_series(1, 4000) g");
    w.commit();
  }
  { pqxx::nontransaction n(c); n.exec("ANALYZE grocery.hist"); }

  json r;
  for (int i = 0; i < 40; i++) {
    r = srv->call_table_stats("grocery", "hist");
    if (!r["columns"]["id"]["histogram_bounds"].is_null()) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  const auto& id = r["columns"]["id"];
  ASSERT_TRUE(id.contains("histogram_bounds")) << r.dump(2);
  ASSERT_FALSE(id["histogram_bounds"].is_null())
      << "a column with 2000 distinct values must have a histogram: " << r.dump(2);

  for (const char* k : {"low", "mid", "high", "count"})
    EXPECT_TRUE(id["histogram_bounds"].contains(k)) << k;
  EXPECT_GT(id["histogram_bounds"]["count"].get<int>(), 1);

  // Bounded on purpose. The array is statistics_target wide, and inlining it
  // per column is the unbounded-payload defect this project already has one of.
  EXPECT_EQ(id["histogram_bounds"].size(), 4u)
      << "three points and a count, not the whole array";

  // The bounds keep the column's own JSON type -- an integer column gives
  // numbers, not stringified numbers -- so they compare directly, and compare
  // equal to what columnHistogram returns for the same column.
  EXPECT_TRUE(id["histogram_bounds"]["low"].is_number()) << id.dump(2);
  EXPECT_LE(id["histogram_bounds"]["low"].get<long long>(),
            id["histogram_bounds"]["high"].get<long long>());

  // The skewed value is the frequent one, and it is what the other half of the
  // test matrix uses.
  ASSERT_FALSE(id["most_common_vals"].is_null()) << r.dump(2);

  // A column whose values are all common has no histogram at all, and that is
  // a null rather than an empty object -- the caller has to be able to tell.
  const auto& label = r["columns"]["label"];
  EXPECT_TRUE(label["histogram_bounds"].is_null()) << r.dump(2);

  { pqxx::work w(c); w.exec("DROP TABLE grocery.hist"); w.commit(); }
}

TEST_F(PostgresMCPServerTest, StatsSeparateManualVacuumFromAutovacuum) {
  // Through 4.1.1 both statistics tools returned
  // GREATEST(last_vacuum, last_autovacuum) under the name last_vacuum, and the
  // same for analyze. That collapsed the one distinction the fields exist to
  // draw: a table kept alive by a cron job and a table autovacuum is reaching
  // both reported "vacuumed recently", and the first is a finding while the
  // second is health. The names now mean what pg_stat_user_tables means by
  // them.
  pqxx::connection c(test_url);
  {
    pqxx::work w(c);
    w.exec("CREATE TABLE grocery.vac_split (id int)");
    w.exec("INSERT INTO grocery.vac_split SELECT generate_series(1, 50)");
    w.commit();
  }
  { pqxx::nontransaction n(c); n.exec("ANALYZE grocery.vac_split"); }

  // Statistics reporting is not synchronous on every supported major: the
  // PostgreSQL 14 collector flushes on an interval rather than at statement
  // end, so this polls rather than asserting on the first read.
  json r;
  for (int i = 0; i < 40; i++) {
    r = srv->call_table_stats("grocery", "vac_split");
    if (!r["last_analyze"].is_null()) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  ASSERT_TRUE(r.contains("last_analyze"));
  ASSERT_TRUE(r.contains("last_autoanalyze"));
  ASSERT_TRUE(r.contains("last_vacuum"));
  ASSERT_TRUE(r.contains("last_autovacuum"));

  EXPECT_FALSE(r["last_analyze"].is_null())
      << "ANALYZE was just run by hand: " << r.dump(2);
  EXPECT_TRUE(r["last_autoanalyze"].is_null())
      << "autovacuum has not touched a table created seconds ago; a non-null "
         "here means the two columns are still merged: " << r.dump(2);

  // estimated_from stays the GREATEST of all four: it dates relpages and
  // reltuples, which any of them refreshes equally, so the merge is correct
  // there and only there.
  EXPECT_EQ(r["estimated_from"], r["last_analyze"]) << r.dump(2);

  { pqxx::work w(c); w.exec("DROP TABLE grocery.vac_split"); w.commit(); }
}

TEST_F(PostgresMCPServerTest, TheCacheIsBoundedAndEvictsTheLeastRecentlyUsed) {
  // The TTL alone does not bound the cache. A sweep releases one connection per
  // member, so a registry of 400 databases holds 400 open sockets for the full
  // minute after a single group sweep. macOS ships a 256 file-descriptor limit,
  // so that does not present as "slow" -- it presents as a wall of connect
  // failures from the members that ran after the limit was hit, which reads as
  // an unreachable fleet rather than a local resource limit.
  //
  // Cap of 4 rather than the shipped kMaxIdle, so the test states its own bound
  // instead of depending on a constant it is not testing.
  ConnectionCache cache{std::chrono::seconds{60}, 4};
  pglicht::ConnConfig cfg;
  cfg.conninfo = test_url;

  for (int i = 0; i < 10; i++) {
    cfg.name = "c" + std::to_string(i);
    Session s{cfg, std::nullopt, &cache, cfg.name};
    s.txn().exec("SELECT 1");
  }
  EXPECT_EQ(cache.idle_count(), 4u) << "the cache grew past its cap";

  // Which four survive is the whole point: evicting arbitrarily would throw
  // away the connection the next call is most likely to want. The four most
  // recently released must be the ones kept.
  EXPECT_EQ(cache.take("c0"), nullptr) << "the least recently used entry survived";
  EXPECT_EQ(cache.take("c5"), nullptr) << "an entry past the cap survived";
  EXPECT_NE(cache.take("c9"), nullptr) << "the most recently released entry was evicted";
  EXPECT_NE(cache.take("c6"), nullptr) << "the oldest of the survivors was evicted";
}

TEST_F(PostgresMCPServerTest, AConnectionKilledUnderneathIsReplaced) {
  // idle_session_timeout, a server restart, a NAT table that forgot us: a
  // cached socket can be dead by the time the next call wants it, and there is
  // no way to know but to use it. The retry is safe because nothing of the
  // caller's has run at that point -- only BEGIN and the setup batch.
  ConnectionCache cache{std::chrono::seconds{60}};
  pglicht::ConnConfig cfg;
  cfg.name = "t";
  cfg.conninfo = test_url;

  int victim = 0;
  {
    Session s{cfg, std::nullopt, &cache, "t"};
    victim = s.txn().exec("SELECT pg_backend_pid()")[0][0].as<int>();
  }
  ASSERT_EQ(cache.idle_count(), 1u);

  // Kill the cached backend from outside.
  //
  // This can only be staged on a direct connection. Behind a transaction-mode
  // pooler the Session has already handed its server backend back to the pool,
  // so the killer is liable to be assigned that very backend and terminate
  // itself -- and more fundamentally, what pg_licht holds there is a
  // connection to the pooler, not a PostgreSQL backend, so "the connection was
  // killed underneath us" is not a thing SQL can arrange. The retry path this
  // test covers is unchanged either way; only the way to provoke it is not
  // available.
  try {
    pqxx::connection killer(test_url);
    pqxx::nontransaction n(killer);
    n.exec("SELECT pg_terminate_backend(" + std::to_string(victim) + ")");
  } catch (const std::exception& e) {
    GTEST_SKIP() << "cannot terminate a specific backend here (pooled?): " << e.what();
  }

  // The next session must succeed anyway, on a different backend.
  Session s{cfg, std::nullopt, &cache, "t"};
  const int replacement = s.txn().exec("SELECT pg_backend_pid()")[0][0].as<int>();
  EXPECT_NE(replacement, victim) << "reused a terminated backend";
}

TEST_F(PostgresMCPServerTest, ReuseSurvivesWhateverTheTransportIs) {
  // The property that has to hold everywhere, pooled or not: consecutive calls
  // on a reused connection keep answering correctly. Stated separately from
  // the backend-killing test above, which can only be staged directly.
  for (int i = 0; i < 8; i++) {
    json r = srv->call_schemas();
    ASSERT_TRUE(r.is_object()) << "call " << i;
  }
  EXPECT_TRUE(srv->call_table("grocery", "users").contains("columns"));
  EXPECT_TRUE(srv->call_table_stats("grocery", "users").contains("rows"));
}

// --- pg_wait_sampling, pg_stat_kcache, pg_qualstats ---
//
// All three keep their counters in shared memory and so need
// shared_preload_libraries, which cpp/test/run-pooled-tests.sh sets and the
// stock postgres Docker image does not. The suite therefore works out, per
// extension, whether it is usable here, and each test skips when its
// extension is not -- unless PGLICHT_REQUIRE_PRELOAD_EXTENSIONS is set, which
// the pooled CI job does because it installs them on purpose, and where a skip
// would mean something broke while looking like something merely absent.
class PreloadExtTest : public ::testing::Test {
protected:
  static pqxx::connection* admin;
  static PostgresMCPServer* srv;
  static std::string dbname;
  static std::string url;
  static std::set<std::string> usable;   // extensions answering from shared memory
  static bool hypopg;

  // A constant no statistic of ours would contain by accident, so finding it
  // anywhere in an answer means a constant leaked.
  static constexpr const char* kSecret = "424242";

  static void SetUpTestSuite() {
    const char* env_url = std::getenv("DATABASE_URL");
    if (!env_url) return;
    std::string base = env_url;
    dbname = "pg_licht_preload_" + std::to_string(getpid());
    try {
      admin = new pqxx::connection(base);
      {
        pqxx::nontransaction n(*admin);
        n.exec("CREATE DATABASE \"" + dbname + "\"");
      }
      std::regex dbname_re(R"(\bdbname\s*=\s*\S+)");
      url = std::regex_search(base, dbname_re)
        ? std::regex_replace(base, dbname_re, "dbname=" + dbname)
        : base + " dbname=" + dbname;

      pqxx::connection c(url);
      {
        pqxx::work t(c);
        t.exec("CREATE SCHEMA extensions");
        t.exec("CREATE TABLE public.orders (id bigint GENERATED ALWAYS AS IDENTITY "
               "PRIMARY KEY, customer_id int NOT NULL, amount numeric NOT NULL)");
        t.exec("INSERT INTO public.orders (customer_id, amount) "
               "SELECT g % 500, g % 97 FROM generate_series(1, 20000) AS g");
        t.exec("ANALYZE public.orders");
        t.commit();
      }
      // One transaction each: CREATE EXTENSION fails outright where the
      // package is absent, and a failure must not take the others with it.
      // pg_stat_kcache requires pg_stat_statements, so that goes first.
      for (const char* ext : {"pg_stat_statements", "pg_stat_kcache", "pg_wait_sampling",
                              "pg_qualstats", "hypopg"}) {
        try {
          pqxx::work t(c);
          t.exec(std::string("CREATE EXTENSION ") + ext + " SCHEMA extensions");
          t.commit();
        } catch (const std::exception&) {}
      }

      // The workload, from a session of its own so the extensions record it
      // as another backend's. sample_rate is user-settable, and 1 makes
      // pg_qualstats record every statement instead of one in max_connections.
      {
        pqxx::connection w(url);
        pqxx::nontransaction n(w);
        try { n.exec("SET pg_qualstats.sample_rate = 1"); } catch (const std::exception&) {}
        for (int i = 0; i < 20; i++) {
          n.exec("SELECT count(*) FROM public.orders WHERE customer_id = " +
                 std::string(kSecret));
          n.exec("SELECT count(*) FROM public.orders WHERE amount > 90");
        }
        // A misestimate on purpose: rows the statistics have never seen, so
        // the planner expects next to none and gets thousands.
        n.exec("ALTER TABLE public.orders SET (autovacuum_enabled = off)");
        n.exec("INSERT INTO public.orders (customer_id, amount) "
               "SELECT 1, 12345 FROM generate_series(1, 5000)");
        for (int i = 0; i < 3; i++)
          n.exec("SELECT count(*) FROM public.orders WHERE amount = 12345");
        // Long enough for pg_wait_sampling's 10 ms collector to see it.
        n.exec("SELECT pg_sleep(0.3)");
      }

      srv = new PostgresMCPServer(url);
      auto ok = [](const json& r) { return !r.contains("error"); };
      if (ok(srv->call_wait_event_profile())) usable.insert("pg_wait_sampling");
      if (ok(srv->call_statement_kernel_stats())) usable.insert("pg_stat_kcache");
      if (ok(srv->call_predicate_stats())) usable.insert("pg_qualstats");
      {
        pqxx::work t(c);
        hypopg = !t.exec("SELECT 1 FROM pg_extension WHERE extname = 'hypopg'").empty();
      }
    } catch (const std::exception&) {
      // Most likely no CREATE DATABASE here; every test below then skips.
    }
  }

  static void TearDownTestSuite() {
    delete srv; srv = nullptr;
    if (admin) {
      try {
        pqxx::nontransaction n(*admin);
        n.exec("DROP DATABASE IF EXISTS \"" + dbname + "\" WITH (FORCE)");
      } catch (const std::exception&) {}
      delete admin; admin = nullptr;
    }
  }

  // Whether a test may run against `ext`, failing instead of skipping where
  // the extensions are required.
  static bool have(const std::string& ext) {
    if (srv && usable.count(ext)) return true;
    if (std::getenv("PGLICHT_REQUIRE_PRELOAD_EXTENSIONS"))
      ADD_FAILURE() << "PGLICHT_REQUIRE_PRELOAD_EXTENSIONS is set but " << ext
                    << " is not usable here (installed and preloaded?)";
    return false;
  }
};

pqxx::connection* PreloadExtTest::admin = nullptr;
PostgresMCPServer* PreloadExtTest::srv = nullptr;
std::string PreloadExtTest::dbname;
std::string PreloadExtTest::url;
std::set<std::string> PreloadExtTest::usable;
bool PreloadExtTest::hypopg = false;

// Library loaded, extension not created: the state a test laboratory ran
// in for weeks (pg_wait_sampling preloaded, never created), which this server
// answered with "not installed" and a hint to preload a library that already
// was. A database on the same server without the extensions is exactly it.
TEST_F(PreloadExtTest, APreloadedLibraryWithoutItsExtensionSaysOnlyCreateIsMissing) {
  if (!have("pg_wait_sampling") || !have("pg_stat_kcache") || !have("pg_qualstats")) return;
  const std::string bare = dbname + "_bare";
  {
    pqxx::nontransaction n(*admin);
    n.exec("DROP DATABASE IF EXISTS \"" + bare + "\" WITH (FORCE)");
    n.exec("CREATE DATABASE \"" + bare + "\"");
  }
  const std::string bare_url = std::regex_replace(url, std::regex("dbname=\\S+"), "dbname=" + bare);
  {
    PostgresMCPServer b(bare_url);
    for (const auto& [tool, lib] : std::vector<std::pair<json, std::string>>{
           {b.call_wait_event_profile(), "pg_wait_sampling"},
           {b.call_statement_kernel_stats(), "pg_stat_kcache"},
           {b.call_predicate_stats(), "pg_qualstats"}}) {
      ASSERT_TRUE(tool.contains("error")) << lib << ": " << tool.dump(2);
      EXPECT_NE(tool["error"].get<std::string>().find("preloaded but not created"), std::string::npos)
        << lib << ": " << tool.dump(2);
      EXPECT_EQ(tool["hint"].get<std::string>().find("shared_preload_libraries"), std::string::npos)
        << lib << ": the hint still says to preload it: " << tool.dump(2);
      EXPECT_EQ(tool.value("library_loaded", json()), true) << lib;
    }
    json p = b.call_check_privileges();
    ASSERT_TRUE(p.contains("extensions")) << p.dump(2);
    for (const char* lib : {"pg_wait_sampling", "pg_stat_kcache", "pg_qualstats"}) {
      const json& e = p["extensions"][lib];
      EXPECT_EQ(e.value("library_loaded", json()), true) << lib << ": " << e.dump();
      EXPECT_EQ(e.value("extension_created", json()), false) << lib << ": " << e.dump();
      EXPECT_EQ(e.value("functional", json()), false) << lib << ": " << e.dump();
    }
    bool said = false;
    for (const auto& d : p.value("denied", json::array()))
      if (d.value("tool", "") == "waitEventProfile" &&
          d.value("reason", "").find("preloaded, but the extension is not created") != std::string::npos)
        said = true;
    EXPECT_TRUE(said) << p.dump(2);
    // pgstattuple is packaged here and not created in this database: one
    // CREATE EXTENSION away, and the reason says so. Through 4.6 it said only
    // "not installed", the same as for an extension whose package is absent.
    bool one_command = false;
    for (const auto& d : p.value("denied", json::array()))
      if (d.value("tool", "") == "tableBloat" &&
          d.value("reason", "").find("available on this server: CREATE EXTENSION pgstattuple;")
            != std::string::npos)
        one_command = true;
    EXPECT_TRUE(one_command) << p.dump(2);
  }
  {
    pqxx::nontransaction n(*admin);
    n.exec("DROP DATABASE IF EXISTS \"" + bare + "\" WITH (FORCE)");
  }
  // And where they are created: all three facts true.
  json full = srv->call_check_privileges();
  for (const char* lib : {"pg_wait_sampling", "pg_stat_kcache", "pg_qualstats"}) {
    const json& e = full["extensions"][lib];
    EXPECT_EQ(e.value("library_loaded", json()), true) << lib << ": " << e.dump();
    EXPECT_EQ(e.value("extension_created", json()), true) << lib << ": " << e.dump();
    EXPECT_EQ(e.value("functional", json()), true) << lib << ": " << e.dump();
  }
}

// A query that fails is reported as failing, never as a fact about the
// extension. A test laboratory's own script printed "wait sampling unavailable" when its
// query broke against a server where wait sampling worked (October 2026); this
// server's promise is the opposite, and this holds it to it. The failure here
// is real and deterministic: another session holds the extension's view under
// ACCESS EXCLUSIVE, and the tool's connection has a short statement_timeout.
TEST_F(PreloadExtTest, AFailedQueryIsAnErrorNeverAnExtensionState) {
  if (!have("pg_wait_sampling")) return;
  pqxx::connection holder(url);
  pqxx::work h(holder);
  const std::string sch = h.query_value<std::string>(
    "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
    "WHERE e.extname = 'pg_wait_sampling'");
  h.exec("LOCK TABLE " + h.quote_name(sch) + ".pg_wait_sampling_profile IN ACCESS EXCLUSIVE MODE");

  std::string ini;
  {
    std::istringstream in(url);
    std::string tok;
    ini = "[default]\nstatement_timeout_ms = 300\n";
    while (in >> tok) {
      const auto eq = tok.find('=');
      if (eq != std::string::npos) ini += tok.substr(0, eq) + " = " + tok.substr(eq + 1) + "\n";
    }
  }
  TempIni f(ini);
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(f.path(), "pg-licht-test"));
  json r = s.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                       {"params", {{"name", "waitEventProfile"}, {"arguments", json::object()}}}});
  h.abort();
  const std::string text = r.dump();
  ASSERT_TRUE(r.contains("result")) << text;
  EXPECT_TRUE(r["result"].value("isError", false)) << "a failed query was not an error: " << text;
  EXPECT_NE(text.find("statement_timeout"), std::string::npos) << text;
  for (const char* state : {"not installed", "not created", "not in shared_preload_libraries",
                            "too old", "unavailable"})
    EXPECT_EQ(text.find(state), std::string::npos) << "reported as an extension state: " << state;
}

// pg_stat_kcache's counters mean what the platform makes them mean (see
// kernel_counters_for_platform): on Linux the user/system split and the byte
// counts are reported; elsewhere they are null with the reason, so a sampled
// 0.000 cannot be read as a measurement. cpu_time_s, their sum, everywhere.
// The platform is the server's, so this checks whichever one it runs against
// -- the rig is Linux; a FreeBSD server is the other half.
TEST_F(PreloadExtTest, KernelCountersAreReportedOnlyWhereThePlatformMeasuresThem) {
  if (!have("pg_stat_kcache")) return;
  {
    pqxx::connection c(url);
    pqxx::nontransaction n(c);
    n.exec("SELECT count(*) FROM generate_series(1, 2000000)");
  }
  json k = srv->call_statement_kernel_stats(50);
  ASSERT_FALSE(k.contains("error")) << k.dump(2);
  ASSERT_TRUE(k.contains("platform")) << k.dump(2);
  const std::string platform = k["platform"].get<std::string>();
  const bool linux_server = platform.find("linux") != std::string::npos;
  ASSERT_FALSE(k["statements"].empty()) << k.dump(2);
  for (const auto& st : k["statements"]) {
    const json& e = st["exec"];
    ASSERT_TRUE(e.contains("cpu_time_s")) << e.dump();
    if (linux_server) {
      ASSERT_TRUE(e["user_time_s"].is_number()) << e.dump();
      EXPECT_NEAR(e["cpu_time_s"].get<double>(),
                  e["user_time_s"].get<double>() + e["system_time_s"].get<double>(), 1e-9);
    } else {
      for (const char* f : {"user_time_s", "system_time_s", "reads_bytes", "writes_bytes"})
        EXPECT_TRUE(e[f].is_null()) << platform << ": " << f << " arrived as data: " << e.dump();
    }
  }
  if (linux_server) {
    EXPECT_FALSE(k.contains("unavailable")) << k.dump(2);
  } else {
    ASSERT_TRUE(k.contains("unavailable")) << k.dump(2);
    EXPECT_TRUE(k["unavailable"].contains("user_time_s, system_time_s")) << k.dump(2);
    EXPECT_TRUE(k["unavailable"].contains("reads_bytes, writes_bytes")) << k.dump(2);
  }
}

// The profile is summed, not returned raw -- one row per pid, event and
// queryid grows for as long as the server runs -- and a sample count is only
// a time once multiplied by the collector's period, so both must agree.
TEST_F(PreloadExtTest, WaitEventProfileTurnsSamplesIntoTime) {
  if (!have("pg_wait_sampling")) GTEST_SKIP() << "pg_wait_sampling is not usable here";
  json r = srv->call_wait_event_profile();
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["group_by"], "event");
  EXPECT_EQ(r["preloaded"], true);
  const long long period = r["settings"]["profile_period_ms"].get<long long>();
  ASSERT_GT(period, 0);
  ASSERT_FALSE(r["events"].empty()) << r.dump(2);
  bool slept = false;
  for (const auto& e : r["events"]) {
    EXPECT_FALSE(e.contains("query_id")) << "group_by=event keeps no query_id";
    EXPECT_EQ(e["estimated_ms"].get<long long>(), e["samples"].get<long long>() * period);
    // Idle background processes are left out by default.
    EXPECT_NE(e["event_type"], "Activity") << e.dump();
    if (e["event_type"] == "Timeout" && e["event"] == "PgSleep") slept = true;
  }
  EXPECT_TRUE(slept) << "the seeded pg_sleep was not sampled: " << r.dump(2);
  EXPECT_GE(r["excluded_idle_samples"].get<long long>(), 0);
}

TEST_F(PreloadExtTest, WaitEventProfileByQueryJoinsToStatementStats) {
  if (!have("pg_wait_sampling")) GTEST_SKIP() << "pg_wait_sampling is not usable here";
  json r = srv->call_wait_event_profile("query", "", 500);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  std::string sleeper;
  for (const auto& e : r["events"]) {
    ASSERT_TRUE(e.contains("query_id"));
    // A queryid is text, never a number a client could round.
    EXPECT_TRUE(e["query_id"].is_string() || e["query_id"].is_null()) << e.dump();
    if (e["event"] == "PgSleep" && e["query_id"].is_string()) sleeper = e["query_id"];
  }
  if (sleeper.empty()) GTEST_SKIP() << "profile_queries is off here, so no queryid was kept";
  json one = srv->call_wait_event_profile("query", sleeper, 500);
  ASSERT_FALSE(one["events"].empty());
  for (const auto& e : one["events"]) EXPECT_EQ(e["query_id"], sleeper);
  EXPECT_THROW(srv->call_wait_event_profile("pid"), std::runtime_error);
  EXPECT_THROW(srv->call_wait_event_profile("", "12; DROP TABLE x"), std::runtime_error);
}

// Read from the pg_stat_kcache() function, per queryid -- not the view of the
// same name, which is summed per database and carries no queryid at all.
TEST_F(PreloadExtTest, StatementKernelStatsIsPerStatementAndJoinsPgStatStatements) {
  if (!have("pg_stat_kcache")) GTEST_SKIP() << "pg_stat_kcache is not usable here";
  json r = srv->call_statement_kernel_stats(500);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["order_by"], "exec_cpu_time");
  EXPECT_GT(r["block_size"].get<int>(), 0);
  ASSERT_FALSE(r["statements"].empty());
  std::string counted;
  for (const auto& s : r["statements"]) {
    ASSERT_TRUE(s["query_id"].is_string()) << s.dump();
    for (const char* phase : {"exec", "plan"}) {
      for (const char* k : {"user_time_s", "system_time_s", "reads_bytes", "writes_bytes",
                            "minflts", "majflts", "nvcsws", "nivcsws"})
        EXPECT_TRUE(s[phase].contains(k)) << phase << "." << k;
      // Always zero on Linux, so deliberately not reported.
      EXPECT_FALSE(s[phase].contains("nswaps"));
      EXPECT_FALSE(s[phase].contains("nsignals"));
    }
    // The suite connects as the role that ran the workload, so nothing is
    // hidden and the pg_stat_statements side must be there.
    if (s["calls"].is_number() && s["calls"].get<long long>() >= 20) counted = s["query_id"];
  }
  ASSERT_FALSE(counted.empty()) << "no statement joined to pg_stat_statements: " << r.dump(2);
  json one = srv->call_statement_kernel_stats(500, counted);
  ASSERT_FALSE(one["statements"].empty());
  for (const auto& s : one["statements"]) EXPECT_EQ(s["query_id"], counted);
  EXPECT_THROW(srv->call_statement_kernel_stats(5, "", "calls; DROP TABLE x"),
               std::runtime_error);
}

// The guarantee that makes this tool admissible at all: pg_qualstats records
// every predicate's literal, and none of it may reach the caller.
TEST_F(PreloadExtTest, PredicateStatsNeverReturnsAConstant) {
  if (!have("pg_qualstats")) GTEST_SKIP() << "pg_qualstats is not usable here";
  // Only a real check if the constant is there to leak: the extension must
  // have recorded it, or the assertion below passes vacuously.
  {
    pqxx::connection c(url);
    pqxx::work t(c);
    const bool recorded = !t.exec(
      std::string("SELECT 1 FROM extensions.pg_qualstats() WHERE constvalue LIKE '%") +
      kSecret + "%'").empty();
    if (!recorded) GTEST_SKIP() << "pg_qualstats.track_constants is off, so there is no "
                                   "constant here to leak";
  }
  json r = srv->call_predicate_stats(500);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["preloaded"], true);
  EXPECT_EQ(r.dump().find(kSecret), std::string::npos) << r.dump(2);
  bool seen = false;
  for (const auto& p : r["predicates"]) {
    if (p["predicate"] == "orders.customer_id = ?") {
      seen = true;
      EXPECT_EQ(p["evaluated_as"], "filter");
      EXPECT_EQ(p["relation"], "orders");
      EXPECT_EQ(p["column"], "customer_id");
      EXPECT_GT(p["filtered"].get<long long>(), 0);
      EXPECT_GT(p["filtered_pct"].get<double>(), 90.0);
      ASSERT_FALSE(p["query_ids"].empty());
      EXPECT_TRUE(p["query_ids"][0].is_string());
    }
  }
  EXPECT_TRUE(seen) << r.dump(2);
  EXPECT_THROW(srv->call_predicate_stats(5, "", "constvalue"), std::runtime_error);
}

// What the documentation says the ratio means, checked rather than asserted:
// the factor by which the row estimate missed. 5,000 rows the statistics have
// never seen, against a planner expecting almost none.
TEST_F(PreloadExtTest, PredicateStatsReportsAMisestimateAsTheFactorItMissedBy) {
  if (!have("pg_qualstats")) GTEST_SKIP() << "pg_qualstats is not usable here";
  json r = srv->call_predicate_stats(500, "", "err_estimate_ratio");
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  bool seen = false;
  for (const auto& p : r["predicates"]) {
    if (p["predicate"] != "orders.amount = ?") continue;
    seen = true;
    ASSERT_TRUE(p["max_err_estimate_ratio"].is_number()) << p.dump();
    EXPECT_GT(p["max_err_estimate_ratio"].get<double>(), 10.0) << p.dump();
    EXPECT_GT(p["mean_err_estimate_num"].get<double>(), 1000.0) << p.dump();
  }
  ASSERT_TRUE(seen) << r.dump(2);
  // And the ranking puts it first: nothing NaN or infinite can outrank it.
  EXPECT_EQ(r["predicates"][0]["predicate"], "orders.amount = ?") << r.dump(2);
}

// Advisor suggests, evaluateIndex tests, neither builds: the suggestion must
// be something evaluateIndex accepts, and nothing may exist afterwards.
TEST_F(PreloadExtTest, SuggestIndexesFeedsEvaluateIndexAndBuildsNothing) {
  if (!have("pg_qualstats")) GTEST_SKIP() << "pg_qualstats is not usable here";
  json r = srv->call_suggest_indexes(1, 1);
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r.dump().find(kSecret), std::string::npos) << r.dump(2);
  std::string ddl, qid;
  for (const auto& i : r["indexes"]) {
    EXPECT_EQ(i["ddl"].get<std::string>().rfind("CREATE INDEX ON ", 0), 0u) << i.dump();
    for (const auto& q : i["query_ids"]) EXPECT_TRUE(q.is_string());
    if (i["ddl"].get<std::string>().find("(customer_id)") != std::string::npos) {
      ddl = i["ddl"];
      if (!i["query_ids"].empty()) qid = i["query_ids"][0];
    }
  }
  ASSERT_FALSE(ddl.empty()) << "no suggestion for the filtered column: " << r.dump(2);
  {
    pqxx::connection c(url);
    pqxx::work t(c);
    EXPECT_EQ(t.exec("SELECT 1 FROM pg_indexes WHERE tablename = 'orders' "
                     "AND indexdef LIKE '%(customer_id)%'").size(), 0u);
  }
  EXPECT_THROW(srv->call_suggest_indexes(1, 101), std::runtime_error);
  EXPECT_THROW(srv->call_suggest_indexes(1, 1, json::array({1})), std::runtime_error);

  if (!hypopg || qid.empty()) GTEST_SKIP() << "hypopg is not installed here";
  json plan = srv->call_explain_query(qid, "", json::array(), false, 0);
  std::string sql;
  if (plan.contains("sql")) {
    sql = plan["sql"];
  } else {
    // 14 and 15: a recovered statement keeps its $n placeholders and only
    // 16's GENERIC_PLAN can plan it, so the caller substitutes a value --
    // which is what the documentation tells them to do, and is checked here
    // rather than skipped.
    ASSERT_TRUE(plan.contains("statement")) << plan.dump(2);
    EXPECT_NE(plan["hint"].get<std::string>().find("GENERIC_PLAN"), std::string::npos);
    sql = std::regex_replace(plan["statement"]["query"].get<std::string>(),
                             std::regex(R"(\$[0-9]+)"), "1");
  }
  json e = srv->call_evaluate_index(sql, json::array({ddl}), json::array());
  ASSERT_FALSE(e.contains("error")) << e.dump(2);
  ASSERT_EQ(e["indexes"].size(), 1u);
  EXPECT_TRUE(e["indexes"][0]["used"].is_boolean());
}

TEST_F(PreloadExtTest, CheckPrivilegesDoesNotDenyAUsableExtension) {
  if (!srv) GTEST_SKIP() << "no database here";
  json r = srv->call_check_privileges();
  const std::map<std::string, std::string> owner = {
    {"waitEventProfile", "pg_wait_sampling"}, {"statementKernelStats", "pg_stat_kcache"},
    {"predicateStats", "pg_qualstats"}, {"suggestIndexes", "pg_qualstats"}};
  for (const auto& d : r.value("denied", json::array())) {
    auto it = owner.find(d["tool"]);
    if (it != owner.end()) {
      EXPECT_EQ(usable.count(it->second), 0u) << d.dump() << " though it answers here";
    }
  }
}

// --- The failure paths of the extension-backed tools ---
//
// Coverage showed every one of these unexecuted: the suites above run where
// each extension is installed, current and preloaded, so "too old", "not
// installed", "not permitted", "moved while running" and "installed but not
// preloaded" -- the answers a real deployment gets first -- were checked by
// hand once and never again. Each is set up here for real rather than mocked.
namespace {

// A connection string for `db` on the server `base` points at.
std::string with_dbname(const std::string& base, const std::string& db) {
  static const std::regex dbname_re(R"(\bdbname\s*=\s*\S+)");
  return std::regex_search(base, dbname_re)
    ? std::regex_replace(base, dbname_re, "dbname=" + db)
    : base + " dbname=" + db;
}

// The same, logged in as `role` -- or "" when this environment cannot: peer
// authentication refuses the login, or a forced-user pooler hands back the
// superuser's session whichever role was asked for.
std::string as_role(const std::string& url, const std::string& role) {
  const std::string u = std::regex_replace(url, std::regex(R"(\buser\s*=\s*\S+)"), "") +
                        " user=" + role;
  try {
    pqxx::connection probe(u);
    pqxx::work t(probe);
    if (t.exec("SELECT current_user")[0][0].as<std::string>() == role) return u;
  } catch (const std::exception&) {}
  return "";
}

// Runs `sql` in its own transaction, true if it worked: a package absent from
// this machine fails CREATE EXTENSION, and that is a reason to skip one case,
// not to fail the rest.
bool try_exec(const std::string& url, const std::string& sql) {
  try {
    pqxx::connection c(url);
    pqxx::work t(c);
    t.exec(sql);
    t.commit();
    return true;
  } catch (const std::exception&) {
    return false;
  }
}

}  // namespace

// Old versions, missing, not permitted, and moved -- on the primary, where the
// libraries are preloaded, so each gate is reached for its own reason.
class ExtensionEdgeTest : public ::testing::Test {
protected:
  static std::string base, db, url, role;
  static bool created;

  static void SetUpTestSuite() {
    const char* env = std::getenv("DATABASE_URL");
    if (!env) return;
    base = env;
    db = "pg_licht_extedge_" + std::to_string(getpid());
    role = "licht_extedge_" + std::to_string(getpid());
    try {
      pqxx::connection admin(base);
      pqxx::nontransaction n(admin);
      n.exec("CREATE DATABASE \"" + db + "\"");
      n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
      n.exec("CREATE ROLE \"" + role + "\" LOGIN");
      url = with_dbname(base, db);
      pqxx::connection c(url);
      pqxx::work t(c);
      t.exec("CREATE TABLE public.t (id int)");
      t.exec("INSERT INTO public.t SELECT generate_series(1, 100)");
      t.exec("GRANT CONNECT ON DATABASE \"" + db + "\" TO \"" + role + "\"");
      t.exec("GRANT SELECT ON public.t TO \"" + role + "\"");
      t.commit();
      created = true;
    } catch (const std::exception&) {}
  }

  static void TearDownTestSuite() {
    if (!created) return;
    try {
      pqxx::connection admin(base);
      pqxx::nontransaction n(admin);
      n.exec("DROP DATABASE IF EXISTS \"" + db + "\" WITH (FORCE)");
      n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    } catch (const std::exception&) {}
  }

  void SetUp() override {
    if (!created) GTEST_SKIP() << "no DATABASE_URL, or CREATE DATABASE refused";
  }
};
std::string ExtensionEdgeTest::base, ExtensionEdgeTest::db, ExtensionEdgeTest::url,
            ExtensionEdgeTest::role;
bool ExtensionEdgeTest::created = false;

// An installation older than a tool needs is refused with the update that
// fixes it -- not attempted, which on pg_stat_kcache 2.1 would fail on columns
// that do not exist, and on pg_qualstats 2.0 would return advice whose every
// field is null. predicateStats reads columns 2.0 already has, and must not be
// refused for the advisor's reason.
TEST_F(ExtensionEdgeTest, AnExtensionTooOldForATool) {
  const bool kcache = try_exec(url, "CREATE EXTENSION pg_stat_statements") &&
                      try_exec(url, "CREATE EXTENSION pg_stat_kcache VERSION '2.1.0'");
  const bool qualstats = try_exec(url, "CREATE EXTENSION pg_qualstats VERSION '2.0.4'");
  const bool buffercache = try_exec(url, "CREATE EXTENSION pg_buffercache VERSION '1.2'");
  if (!kcache && !qualstats && !buffercache)
    GTEST_SKIP() << "no old extension version is installable here";
  PostgresMCPServer srv(url);

  if (kcache) {
    json r = srv.call_statement_kernel_stats();
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("2.1.0 is too old"), std::string::npos) << r;
    EXPECT_NE(r["hint"].get<std::string>().find("ALTER EXTENSION pg_stat_kcache UPDATE"),
              std::string::npos) << r;
  }
  if (qualstats) {
    json advice = srv.call_suggest_indexes(1, 1);
    ASSERT_TRUE(advice.contains("error")) << advice.dump(2);
    EXPECT_NE(advice["error"].get<std::string>().find("2.1 or later"), std::string::npos) << advice;
    json preds = srv.call_predicate_stats();
    const std::string e = preds.value("error", "");
    EXPECT_EQ(e.find("too old"), std::string::npos) << "predicateStats needs only 2.0: " << preds;
  }
  if (buffercache) {
    json r = srv.call_buffer_cache_summary();
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("1.4"), std::string::npos) << r;
  }
}

// pgstattuple through its whole life on one server: absent, then denied to a
// role without the grant, then installed, then moved to another schema while
// the location is cached -- the one call that fails on the stale schema must
// say "not installed" and forget it, and the next must find it again.
TEST_F(ExtensionEdgeTest, PgstattupleMissingDeniedAndMovedWhileRunning) {
  PostgresMCPServer srv(url);
  json absent = srv.call_table_bloat("public", "t", false);
  ASSERT_TRUE(absent.contains("error")) << absent.dump(2);
  EXPECT_NE(absent["error"].get<std::string>().find("pgstattuple is not installed"),
            std::string::npos) << absent;

  if (!try_exec(url, "CREATE SCHEMA a") || !try_exec(url, "CREATE SCHEMA b") ||
      !try_exec(url, "CREATE EXTENSION pgstattuple SCHEMA a"))
    GTEST_SKIP() << "pgstattuple is not installable here";

  const std::string bare = as_role(url, role);
  if (!bare.empty()) {
    try_exec(url, "GRANT USAGE ON SCHEMA a TO \"" + role + "\"");
    PostgresMCPServer unpriv(bare);
    json denied = unpriv.call_table_bloat("public", "t", false);
    ASSERT_TRUE(denied.contains("error")) << denied.dump(2);
    EXPECT_NE(denied["hint"].get<std::string>().find("pg_stat_scan_tables"),
              std::string::npos) << denied;
  }

  json first = srv.call_table_bloat("public", "t", false);
  ASSERT_FALSE(first.contains("error")) << first.dump(2);   // location now cached: a

  ASSERT_TRUE(try_exec(url, "ALTER EXTENSION pgstattuple SET SCHEMA b"));
  json stale = srv.call_table_bloat("public", "t", false);
  ASSERT_TRUE(stale.contains("error")) << stale.dump(2);
  EXPECT_NE(stale["error"].get<std::string>().find("not installed"), std::string::npos) << stale;
  json found = srv.call_table_bloat("public", "t", false);
  EXPECT_FALSE(found.contains("error")) << "the moved extension was not found again: "
                                        << found.dump(2);
}

// Installed but not preloaded, on the rig's logical subscriber: the same
// binaries and packages as the primary, and nothing preloaded. pg_stat_kcache
// refuses CREATE EXTENSION outright there ("can only be loaded via
// shared_preload_libraries"), so it cannot be put in this state on a live
// server and is not tested here; the other three go through the same refusal.
class NotPreloadedTest : public ::testing::Test {
protected:
  static std::string sub, db, url, role;
  static std::set<std::string> installed;

  static void SetUpTestSuite() {
    const char* env = std::getenv("SUBSCRIBER_URL");
    if (!env) return;
    sub = env;
    db = "pg_licht_nopreload_" + std::to_string(getpid());
    role = "licht_nopreload_" + std::to_string(getpid());
    try {
      pqxx::connection admin(sub);
      pqxx::nontransaction n(admin);
      n.exec("CREATE DATABASE \"" + db + "\"");
      n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
      n.exec("CREATE ROLE \"" + role + "\" LOGIN");
      url = with_dbname(sub, db);
      for (const char* ext : {"pg_wait_sampling", "pg_qualstats"})
        if (try_exec(url, std::string("CREATE EXTENSION ") + ext)) installed.insert(ext);
      try_exec(url, "GRANT CONNECT ON DATABASE \"" + db + "\" TO \"" + role + "\"");
    } catch (const std::exception&) {}
  }

  static void TearDownTestSuite() {
    if (db.empty() || sub.empty()) return;
    try {
      pqxx::connection admin(sub);
      pqxx::nontransaction n(admin);
      n.exec("DROP DATABASE IF EXISTS \"" + db + "\" WITH (FORCE)");
      n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    } catch (const std::exception&) {}
  }

  void SetUp() override {
    if (sub.empty()) GTEST_SKIP() << "no SUBSCRIBER_URL; run cpp/test/run-pooled-tests.sh";
    if (installed.empty()) GTEST_SKIP() << "no preload extension is installable here";
  }

  static void expect_not_preloaded(const json& r, const std::string& lib) {
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("not in shared_preload_libraries"),
              std::string::npos) << r;
    EXPECT_NE(r["hint"].get<std::string>().find("shared_preload_libraries"),
              std::string::npos) << r;
    EXPECT_NE(r["error"].get<std::string>().find(lib), std::string::npos) << r;
  }
};
std::string NotPreloadedTest::sub, NotPreloadedTest::db, NotPreloadedTest::url,
            NotPreloadedTest::role;
std::set<std::string> NotPreloadedTest::installed;

// A superuser can read shared_preload_libraries, so each tool refuses before
// running anything -- and checkPrivileges says the same.
TEST_F(NotPreloadedTest, ASuperuserIsToldBeforeAnythingRuns) {
  PostgresMCPServer srv(url);
  if (installed.count("pg_wait_sampling"))
    expect_not_preloaded(srv.call_wait_event_profile(), "pg_wait_sampling");
  if (installed.count("pg_qualstats")) {
    expect_not_preloaded(srv.call_predicate_stats(), "pg_qualstats");
    expect_not_preloaded(srv.call_suggest_indexes(1, 1), "pg_qualstats");
  }
  json p = srv.call_check_privileges();
  std::set<std::string> denied;
  for (const auto& d : p.value("denied", json::array()))
    if (d["reason"].get<std::string>().find("shared_preload_libraries") != std::string::npos)
      denied.insert(d["tool"].get<std::string>());
  if (installed.count("pg_wait_sampling")) {
    EXPECT_TRUE(denied.count("waitEventProfile")) << p;
  }
  if (installed.count("pg_qualstats")) {
    EXPECT_TRUE(denied.count("predicateStats")) << p;
    EXPECT_TRUE(denied.count("suggestIndexes")) << p;
  }
}

// A bare role cannot read shared_preload_libraries, so the refusal has to come
// from somewhere else. pg_wait_sampling raises when it has no shared memory,
// and that error is recognised. pg_qualstats raises nothing at all -- it
// quietly answers from the calling session alone -- and is caught by its own
// setting's context once it has loaded: the case that would otherwise be an
// empty answer indistinguishable from a real one.
TEST_F(NotPreloadedTest, ABareRoleIsToldTooEvenWhenNothingRaises) {
  const std::string bare = as_role(url, role);
  if (bare.empty()) GTEST_SKIP() << "cannot log in as an unprivileged role here";
  PostgresMCPServer srv(bare);
  if (installed.count("pg_wait_sampling"))
    expect_not_preloaded(srv.call_wait_event_profile(), "pg_wait_sampling");
  if (installed.count("pg_qualstats")) {
    json preds = srv.call_predicate_stats();
    expect_not_preloaded(preds, "pg_qualstats");
    EXPECT_NE(preds.value("detail", "").find("this session's own"), std::string::npos) << preds;
    expect_not_preloaded(srv.call_suggest_indexes(1, 1), "pg_qualstats");
  }
}

// --- evaluateIndex (hypopg) ---

namespace {
bool hypopg_available(PostgresMCPServer& s) {
  json r = s.call_evaluate_index("SELECT 1", json::array({"CREATE INDEX ON grocery.users (name)"}),
                                 json::array());
  const bool present = !(r.contains("error") &&
                         r["error"].get<std::string>().find("not installed") != std::string::npos);
  // On a developer machine a missing hypopg is a reason to skip. In CI it is
  // installed on purpose -- the pooled job is the only place the reset bracket
  // can be proved -- so there a skip would mean something broke while looking
  // exactly like something merely absent. PGLICHT_REQUIRE_HYPOPG turns that
  // silence into a failure.
  if (!present && std::getenv("PGLICHT_REQUIRE_HYPOPG"))
    ADD_FAILURE() << "PGLICHT_REQUIRE_HYPOPG is set but hypopg is not installed: "
                  << r.dump();
  return present;
}
}  // namespace

TEST_F(PostgresMCPServerTest, EvaluateIndexShowsWhetherThePlannerWouldUseIt) {
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  json r = srv->call_evaluate_index(
      "SELECT id FROM grocery.orders WHERE amount = 10",
      json::array({"CREATE INDEX ON grocery.orders (amount)"}), json::array());
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  ASSERT_EQ(r["indexes"].size(), 1u);
  // "used" is the point of the tool: a proposed index the planner ignores is
  // the common case, and a cost figure alone hides it.
  EXPECT_TRUE(r["indexes"][0].contains("used"));
  EXPECT_TRUE(r["indexes"][0]["used"].is_boolean());
  EXPECT_TRUE(r["indexes"][0].contains("estimated_size"));
  EXPECT_TRUE(r["baseline"].contains("plan"));
  EXPECT_TRUE(r["hypothetical"].contains("plan"));
  EXPECT_GT(r["baseline"]["total_cost"].get<double>(), 0.0);
}

TEST_F(PostgresMCPServerTest, EvaluateIndexBuildsNothingAndKeepsTheGuard) {
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  const std::string before = srv->call_table("grocery", "orders")["indexes"].dump();
  srv->call_evaluate_index("SELECT id FROM grocery.orders WHERE amount = 10",
                           json::array({"CREATE INDEX ON grocery.orders (amount)"}),
                           json::array());
  // Nothing was built: a hypothetical index exists only in backend memory.
  EXPECT_EQ(srv->call_table("grocery", "orders")["indexes"].dump(), before);
  // And the read-only guard is untouched by having planned against one.
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "explainQuery"},
                                      {"arguments", {{"sql", "SELECT 1"}}}}}});
  EXPECT_FALSE(r["result"]["isError"].get<bool>()) << r.dump(2);
}

TEST_F(PostgresMCPServerTest, AHypotheticalIndexDoesNotLeakToTheNextCall) {
  // The reason the reset bracket exists. Measured against hypopg 1.4.3: a
  // hypothetical index survives ROLLBACK, survives into a new transaction, and
  // survives DISCARD ALL -- PgBouncer's default server_reset_query, which in
  // transaction mode it does not even run unless server_reset_query_always is
  // set, and which does not clear hypopg when it does run. Behind a
  // transaction pooler that means one caller's hypothetical index would
  // reshape the next caller's plans, silently, with nothing the pooler can be
  // configured to do about it.
  //
  // A direct connection is fresh every call, so this can only ever fail behind
  // the pooler; it passes trivially otherwise rather than failing spuriously.
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  const char* sql = "SELECT id FROM grocery.orders WHERE amount = 10";

  json first = srv->call_evaluate_index(
      sql, json::array({"CREATE INDEX ON grocery.orders (amount)"}), json::array());
  ASSERT_FALSE(first.contains("error")) << first.dump(2);
  const double baseline = first["baseline"]["total_cost"].get<double>();

  // A second call must see the same baseline. If the first call's index had
  // leaked onto the backend, this baseline would already be planning with it.
  for (int i = 0; i < 3; i++) {
    json again = srv->call_evaluate_index(
        sql, json::array({"CREATE INDEX ON grocery.orders (id)"}), json::array());
    ASSERT_FALSE(again.contains("error")) << again.dump(2);
    EXPECT_DOUBLE_EQ(again["baseline"]["total_cost"].get<double>(), baseline)
        << "a hypothetical index leaked onto a pooled backend";
    EXPECT_EQ(again["indexes"].size(), 1u) << "a previous call's index is still present";
  }
  // And an ordinary explain must not be planning against one either.
  json plain = srv->call_explain_query("", sql, json::array(), false, 0);
  EXPECT_EQ(plain.dump().find("btree_orders"), std::string::npos)
      << "explainQuery is planning against a leaked hypothetical index";
}

TEST_F(PostgresMCPServerTest, EvaluateIndexAnswersWhetherAnIndexIsSafeToDrop) {
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  // The fixture tables are a handful of rows, where a sequential scan costs the
  // same as an index scan and hiding the index changes nothing. The signal only
  // exists once the table is big enough for the planner to care.
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP TABLE IF EXISTS grocery.hypo_probe");
    n.exec("CREATE TABLE grocery.hypo_probe (id bigint PRIMARY KEY, pad text)");
    n.exec("INSERT INTO grocery.hypo_probe "
           "SELECT g, repeat('x', 80) FROM generate_series(1, 20000) g");
    n.exec("ANALYZE grocery.hypo_probe");
  }
  json r = srv->call_evaluate_index("SELECT pad FROM grocery.hypo_probe WHERE id = 4242",
                                    json::array(), json::array({"grocery.hypo_probe_pkey"}));
  if (r.contains("error") &&
      r["error"].get<std::string>().find("1.4.0") != std::string::npos) {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP TABLE IF EXISTS grocery.hypo_probe");
    GTEST_SKIP() << "hypopg predates hypopg_hide_index";
  }
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  ASSERT_TRUE(r.contains("hidden"));
  // Hiding the primary key must make the plan worse; that is the whole signal
  // that the index is not safe to drop.
  EXPECT_GT(r["hypothetical"]["total_cost"].get<double>(),
            r["baseline"]["total_cost"].get<double>()) << r["baseline"].dump();
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("DROP TABLE IF EXISTS grocery.hypo_probe");
  }
}

TEST_F(PostgresMCPServerTest, EvaluateIndexRefusesAnUnknownIndexClearly) {
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  json r = srv->call_evaluate_index("SELECT 1", json::array(),
                                    json::array({"no_such_index_xyz"}));
  if (r.value("error", "").find("1.4.0") != std::string::npos) GTEST_SKIP();
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  // Named, not a raw server error leaked through.
  EXPECT_NE(r["error"].get<std::string>().find("no index named"), std::string::npos)
      << r.dump(2);
}

// evaluateIndex plans a statement the caller wrote, as explainQuery does, and
// holds its errors to the same rule: a message that can quote a value is not
// passed on.
TEST_F(PostgresMCPServerTest, EvaluateIndexErrorDoesNotQuoteAValue) {
  if (!hypopg_available(*srv)) GTEST_SKIP() << "hypopg is not installed here";
  const json defs = json::array({"CREATE INDEX ON grocery.orders (amount)"});
  std::string said;
  try {
    srv->call_evaluate_index("SELECT 'licht-secret-9131'::int FROM grocery.orders",
                             defs, json::array());
  } catch (const std::exception& e) {
    said = e.what();
  }
  EXPECT_NE(said.find("22P02"), std::string::npos) << said;
  EXPECT_EQ(said.find("licht-secret-9131"), std::string::npos) << said;
  // An error about the statement as written is still PostgreSQL's own.
  said.clear();
  try {
    srv->call_evaluate_index("SELECT no_such_column FROM grocery.orders", defs, json::array());
  } catch (const std::exception& e) {
    said = e.what();
  }
  EXPECT_NE(said.find("no_such_column"), std::string::npos) << said;
}

TEST_F(PostgresMCPServerTest, EvaluateIndexNeedsSomethingToEvaluate) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "evaluateIndex"},
                                      {"arguments", {{"sql", "SELECT 1"}}}}}});
  EXPECT_TRUE(r["result"]["isError"].get<bool>()) << r.dump(2);
}

TEST_F(PostgresMCPServerTest, EvaluateIndexIsNeverSwept) {
  // Same reasoning as explainQuery: the statement is rarely valid elsewhere.
  json tools = srv->call_tools_list();
  for (const auto& t : tools) {
    if (t.value("name", "") != "evaluateIndex") continue;
    EXPECT_FALSE(t["inputSchema"]["properties"].contains("instance"));
    EXPECT_FALSE(t["inputSchema"]["properties"].contains("replication_group"));
    EXPECT_FALSE(t["inputSchema"]["properties"].contains("group"));
  }
}

// --- checkPrivileges ---

TEST_F(PostgresMCPServerTest, CheckPrivilegesCountsEveryToolExactlyOnce) {
  json r = srv->call_check_privileges();
  ASSERT_TRUE(r.contains("tools")) << r.dump(2);
  const size_t total    = r["tools"].get<size_t>();
  const size_t avail    = r["available"].get<size_t>();
  const size_t degraded = r.contains("degraded") ? r["degraded"].size() : 0;
  const size_t denied   = r.contains("denied")   ? r["denied"].size()   : 0;
  // Tools absent from both lists are fully available, so the arithmetic has to
  // close or the count is telling the caller something untrue.
  EXPECT_EQ(avail + degraded + denied, total);
  // Every tool a database can run: the pooler tools need a kind = pgbouncer
  // connection, and counting them here would report them as missing.
  size_t database_tools = 0;
  for (const auto& t : srv->call_tools_list())
    if (t.value("description", "").find("Reads a PgBouncer admin console") == std::string::npos)
      database_tools++;
  EXPECT_EQ(total, database_tools);
  EXPECT_EQ(r["connection"].get<std::string>(), "default");
  EXPECT_FALSE(r["role"].get<std::string>().empty());
}

TEST_F(PostgresMCPServerTest, CheckPrivilegesNamesNoRolesAndNoGrants) {
  // Which predefined role gates a tool is PostgreSQL's business; the caller
  // needs to know what works. And emitting DDL would contradict what this
  // server tells every client about itself -- plans verbatim, no heuristics,
  // no generated DDL -- so an unavailable tool is described, never prescribed.
  const std::string dump = srv->call_check_privileges().dump();
  EXPECT_EQ(dump.find("GRANT"), std::string::npos) << dump;
  EXPECT_EQ(dump.find("memberships"), std::string::npos);
  for (const char* role : {"pg_monitor", "pg_read_all_stats", "pg_read_all_data",
                           "pg_stat_scan_tables", "pg_read_all_settings"})
    EXPECT_EQ(dump.find(role), std::string::npos) << role << " leaked into the payload";
}

TEST_F(PostgresMCPServerTest, CheckPrivilegesSeparatesNotInstalledFromNotPermitted) {
  // Two different fixes for the operator: CREATE EXTENSION versus a grant.
  // Conflating them is the same defect the 42501 handling fixed in 3.2.0.
  json r = srv->call_check_privileges();
  for (const auto& d : r.value("denied", json::array())) {
    const std::string reason = d["reason"].get<std::string>();
    const bool classified = reason.find("not installed") != std::string::npos ||
                            // preloaded, not created: CREATE EXTENSION, still not a grant
                            reason.find("not created") != std::string::npos ||
                            reason.find("restricted to") != std::string::npos ||
                            reason.find("readable only by") != std::string::npos;
    EXPECT_TRUE(classified) << d["tool"] << ": " << reason;
  }
}

// pg_stats is defined WITH (security_barrier) and carries
//   AND (c.relrowsecurity = false OR NOT row_security_active(c.oid))
// so a role that RLS applies to gets NO ROW back, not a filtered one. Every
// statistic then reads null, which is indistinguishable from a table nobody
// has analyzed -- and on a schema where RLS is the convention that is the
// normal case rather than the exceptional one. grocery.orders is analyzed in
// the fixture, so the statistics provably exist while this role cannot see
// them, which is exactly the pair the flag has to tell apart.
TEST_F(PostgresMCPServerTest, StatisticsHiddenByRlsAreNotMistakenForAbsentOnes) {
  const std::string role = "licht_rls_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\" LOGIN");
  }
  {
    // Roles are cluster-wide, so admin_conn (which is on the base database)
    // can create one -- but a grant on a schema or a table is database-scoped
    // and has to be issued where those objects live.
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("GRANT USAGE ON SCHEMA grocery TO \"" + role + "\"");
    n.exec("GRANT SELECT ON grocery.orders TO \"" + role + "\"");
  }
  const std::string url = std::regex_replace(
      test_url, std::regex(R"(\buser\s*=\s*\S+)"), "") + " user=" + role;

  bool usable = false;
  try {
    pqxx::connection probe(url);
    pqxx::work t(probe);
    usable = (t.exec("SELECT current_user")[0][0].as<std::string>() == role);
  } catch (const std::exception&) {
  }
  if (!usable) GTEST_SKIP() << "cannot log in as a non-superuser role here";

  PostgresMCPServer rls{url};

  json ts = rls.call_table_stats("grocery", "orders");
  ASSERT_TRUE(ts.contains("stats_hidden_by_rls")) << ts.dump(2);
  EXPECT_TRUE(ts["stats_hidden_by_rls"].get<bool>());
  // The proof that the nulls are a visibility answer and not an absence one:
  // the fixture ran ANALYZE, and the timestamp survives because it comes from
  // pg_stat_user_tables rather than from pg_stats.
  EXPECT_FALSE(ts["last_analyze"].is_null() && ts["last_autoanalyze"].is_null())
      << "fixture analyzed this table; the timestamp is what proves the "
         "statistics exist while pg_stats hides them";

  json ch = rls.call_column_histogram("grocery", "orders", "amount");
  ASSERT_TRUE(ch.contains("stats_hidden_by_rls")) << ch.dump(2);
  EXPECT_TRUE(ch["stats_hidden_by_rls"].get<bool>());
  EXPECT_TRUE(ch["n_distinct"].is_null());
  ASSERT_TRUE(ch.contains("note"));
  EXPECT_NE(ch["note"].get<std::string>().find("row-level security"), std::string::npos)
      << ch["note"];

  {
    pqxx::connection owner(test_url);
    pqxx::nontransaction n(owner);
    n.exec("REVOKE ALL ON grocery.orders FROM \"" + role + "\"");
    n.exec("REVOKE ALL ON SCHEMA grocery FROM \"" + role + "\"");
  }
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
}

// The owner is exempt from RLS unless FORCE ROW LEVEL SECURITY is set, so the
// flag must be false here even though the table has RLS enabled -- otherwise it
// would report a problem to precisely the role that does not have one.
TEST_F(PostgresMCPServerTest, TheOwnerSeesStatisticsOnAnRlsTable) {
  json ts = srv->call_table_stats("grocery", "orders");
  ASSERT_TRUE(ts.contains("stats_hidden_by_rls")) << ts.dump(2);
  EXPECT_FALSE(ts["stats_hidden_by_rls"].get<bool>());
  ASSERT_TRUE(ts.contains("columns"));
  EXPECT_FALSE(ts["columns"].empty());
}

TEST_F(PostgresMCPServerTest, CheckPrivilegesReportsARestrictedRoleAccurately) {
  const std::string role = "licht_cp_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\" LOGIN");
  }
  const std::string url = std::regex_replace(
      test_url, std::regex(R"(\buser\s*=\s*\S+)"), "") + " user=" + role;

  // Same two ways this cannot be exercised as the buffer-cache test: peer auth
  // refuses the login, and a pooler with a forced user hands back the
  // superuser's session whichever role was asked for.
  bool usable = false;
  try {
    pqxx::connection probe(url);
    pqxx::work t(probe);
    usable = (t.exec("SELECT current_user")[0][0].as<std::string>() == role);
  } catch (const std::exception&) {
  }

  if (usable) {
    PostgresMCPServer unpriv{url};
    json r = unpriv.call_check_privileges();
    EXPECT_EQ(r["role"].get<std::string>(), role);

    std::set<std::string> degraded, denied;
    for (const auto& d : r.value("degraded", json::array())) degraded.insert(d["tool"]);
    for (const auto& d : r.value("denied", json::array()))   denied.insert(d["tool"]);

    // The three that read row data are degraded, never denied: privilege is
    // per object, so this role may still hold SELECT on some tables. Calling
    // them unavailable would be as wrong as calling them available.
    for (const char* t : {"tableStats", "checkKey", "explainQuery"}) {
      EXPECT_TRUE(degraded.count(t)) << t << " should be degraded for a bare role";
      EXPECT_FALSE(denied.count(t)) << t << " is per-object, so it cannot be denied outright";
    }
    // pgstattuple is installed by the fixture, so this is a privilege denial
    // rather than an absent extension.
    EXPECT_TRUE(denied.count("tableBloat"));
    // Both halves of replicationStats fall short for a bare role, and the
    // entry names both.
    EXPECT_TRUE(degraded.count("replicationStats"));
    // roleDependencies reads only world-readable catalogs since it stopped
    // joining pg_authid, so it must not appear at all.
    EXPECT_FALSE(degraded.count("roleDependencies"));
    EXPECT_FALSE(denied.count("roleDependencies"));

    // A monitoring role is still degraded for replicationStats: no predefined
    // role grants pg_replication_origin_status, pg_monitor included. The first
    // version of the tool's own hint said otherwise.
    {
      pqxx::nontransaction n(*admin_conn);
      n.exec("GRANT pg_monitor TO \"" + role + "\"");
    }
    PostgresMCPServer mon{url};
    json m = mon.call_check_privileges();
    bool rs_degraded = false;
    for (const auto& d : m.value("degraded", json::array()))
      if (d["tool"] == "replicationStats") {
        rs_degraded = true;
        const std::string what = d["what"].get<std::string>();
        EXPECT_NE(what.find("origin"), std::string::npos) << what;
        // With pg_monitor the senders are complete, so only origins is named.
        EXPECT_EQ(what.find("columns null"), std::string::npos) << what;
      }
    EXPECT_TRUE(rs_degraded) << m.dump(2);
    // And the origin half really is refused to it, as the entry says.
    json rs = mon.call_replication_stats();
    EXPECT_TRUE(rs["origins"].contains("error")) << rs.dump(2);
    EXPECT_FALSE(rs["replication"].contains("error")) << rs.dump(2);
    EXPECT_NE(r["available"].get<size_t>(), r["tools"].get<size_t>());
    // The catalog is world-readable, so the great majority still works.
    EXPECT_GT(r["available"].get<size_t>(), r["tools"].get<size_t>() * 3 / 4);
  } else {
    GTEST_SKIP() << "cannot log in as an unprivileged role here";
  }

  pqxx::nontransaction n(*admin_conn);
  n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
}

TEST_F(PostgresMCPServerTest, BufferCacheDeniedNamesTheGrantRatherThanTheExtension) {
  // A valid read-only role missing a monitoring grant is a different problem
  // from an absent extension. Reporting it as "not installed" would send the
  // operator to CREATE EXTENSION for something already installed.
  const std::string role = "licht_unpriv_" + std::to_string(getpid());
  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
    n.exec("CREATE ROLE \"" + role + "\" LOGIN");
  }
  const std::string url = std::regex_replace(
      test_url, std::regex(R"(\buser\s*=\s*\S+)"), "") + " user=" + role;

  // Two ways this cannot be exercised, both of which must skip rather than
  // silently pass: peer/ident auth refuses the login outright, and a pooler
  // configured with a forced user (as the local rig's PgBouncer is) hands back
  // the superuser's session no matter which role was asked for.
  bool usable = false;
  std::string actual;
  try {
    pqxx::connection probe(url);
    pqxx::work t(probe);
    actual = t.exec("SELECT current_user")[0][0].as<std::string>();
    usable = (actual == role);
  } catch (const std::exception&) {
    actual = "(could not connect)";
  }

  if (usable) {
    PostgresMCPServer unpriv{url};
    // bufferCacheContents reads the view, which every version of the extension
    // has -- so this reaches the permission check on PostgreSQL 14 and 15 too,
    // where the summary functions do not exist and the version gate would
    // answer first.
    json r = unpriv.call_buffer_cache_contents(5);
    ASSERT_TRUE(r.contains("error")) << r.dump(2);
    EXPECT_NE(r["error"].get<std::string>().find("permission denied"), std::string::npos);
    EXPECT_NE(r["hint"].get<std::string>().find("GRANT pg_monitor"), std::string::npos);
    EXPECT_EQ(r["error"].get<std::string>().find("not installed"), std::string::npos);
  }

  {
    pqxx::nontransaction n(*admin_conn);
    n.exec("DROP ROLE IF EXISTS \"" + role + "\"");
  }
  if (!usable)
    GTEST_SKIP() << "cannot run as an unprivileged role here (got " << actual
                 << "); needs a direct connection with password or trust auth";
}

TEST_F(PostgresMCPServerTest, BufferCacheToolsAreRegistered) {
  json tools = srv->call_tools_list();
  int found = 0;
  for (const auto& t : tools) {
    const std::string n = t.value("name", "");
    if (n == "bufferCacheSummary" || n == "bufferCacheContents") found++;
  }
  EXPECT_EQ(found, 2);
}

// --- observed role ---

TEST_F(PostgresMCPServerTest, SessionObservesRoleOnTheSameRoundTripAsTheGuard) {
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  Session s{reg.get("default")};

  // The development database is a primary. The standby side of this is covered
  // by the pooled rig, which stands up a replica of its own.
  EXPECT_STREQ(s.role(), "primary");
  EXPECT_FALSE(s.in_recovery());

  // The property batching the probe onto the guard's statement could have
  // broken. If SET TRANSACTION READ ONLY ever stopped taking effect, every
  // tool would silently lose its write backstop, so assert it here rather
  // than trust that PQexec keeps running the first statement.
  EXPECT_THROW(s.txn().exec("CREATE TEMP TABLE role_probe_guard(i int)"),
               std::exception);
}

// A physical standby, when the pooled rig provided one. Plain ctest runs have
// no standby and skip: the replica side is genuinely untestable without one,
// and a silently-passing test would be worse than a skipped one.
namespace {
std::string standby_url() {
  const char* u = std::getenv("STANDBY_URL");
  return u ? std::string(u) : std::string();
}
}  // namespace

// Vacuum and analyze are recorded where they run, so on a standby every table
// that has rows reads as never vacuumed and holding no live tuples. Measured
// on PostgreSQL 18. The flag is true of all of them, and the sentence beside
// one table names the standby as the reason, not a crash.
//
// The fixture's database, which the standby has by replay: STANDBY_URL names
// the rig's own, where there is nothing to read.
TEST_F(PostgresMCPServerTest, OnAStandbyEveryTableWithRowsLacksItsCumulativeStatistics) {
  if (standby_url().empty())
    GTEST_SKIP() << "no STANDBY_URL; run cpp/test/run-pooled-tests.sh";
  const std::string url = std::regex_replace(
      standby_url(), std::regex(R"(\bdbname\s*=\s*\S+)"), "dbname=" + test_dbname);
  PostgresMCPServer standby{url};

  json all;
  for (int i = 0; i < 50; i++) {
    all = standby.call_list_table_stats("grocery");
    if (all.contains("users") && all["users"]["rows"].is_number() &&
        all["users"]["rows"].get<double>() > 0)
      break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  ASSERT_TRUE(all.contains("users")) << all.dump(2);

  int flagged = 0;
  for (const auto& [name, t] : all.items()) {
    if (!t["rows"].is_number() || t["rows"].get<double>() <= 0) continue;
    if (t["cumulative_statistics_missing"].is_null()) continue;   // a parent or a view
    EXPECT_EQ(t["cumulative_statistics_missing"], true) << name << ": " << t.dump(2);
    flagged++;
  }
  EXPECT_GT(flagged, 1) << all.dump(2);

  json r = standby.call_table_stats("grocery", "users");
  ASSERT_TRUE(r.contains("note")) << r.dump(2);
  const std::string note = r["note"].get<std::string>();
  EXPECT_NE(note.find("standby"), std::string::npos) << note;
  EXPECT_NE(note.find("primary"), std::string::npos) << note;
  EXPECT_EQ(note.find("rash recovery"), std::string::npos) << note;
  // The same table on the primary, a moment earlier, is in order.
  json here = srv->call_table_stats("grocery", "users");
  EXPECT_EQ(here["cumulative_statistics_missing"], false) << here.dump(2);
}

// A standby can be a sender too, and replay_behind_bytes has its own branch
// for it: pg_current_wal_lsn() raises in recovery, so the minuend there is the
// later of received and replayed WAL. The rig's standby has no replicas of its
// own, so no row reaches the branch -- but the statement is planned and
// type-checked in recovery, which is what this guards. The cascade itself was
// verified by hand; see the comment on replay_behind_bytes.
TEST(ReplicationStatsOnAStandby, RunsInRecoveryWithoutError) {
  if (standby_url().empty())
    GTEST_SKIP() << "no STANDBY_URL; run cpp/test/run-pooled-tests.sh";
  PostgresMCPServer standby{standby_url()};
  json r = standby.call_replication_stats();
  ASSERT_TRUE(r.contains("replication")) << r.dump(2);
  EXPECT_TRUE(r["replication"].is_object()) << r.dump(2);
  EXPECT_FALSE(r["replication"].contains("error")) << r["replication"].dump(2);
}

// The rig streams a second standby off the first, so the first is a cascading
// standby: in recovery and a WAL sender at once. replay_behind_bytes was NULL
// there for every sender until it stopped using pg_current_wal_lsn(), which
// raises in recovery -- exactly the server whose downstream replicas have no
// other byte reading. This is the row the previous test could not reach.
TEST(ReplicationStatsOnAStandby, ACascadingStandbyMeasuresItsSendersInBytes) {
  const char* cascade = std::getenv("CASCADE_URL");
  if (standby_url().empty() || cascade == nullptr)
    GTEST_SKIP() << "no CASCADE_URL; run cpp/test/run-pooled-tests.sh";
  PostgresMCPServer standby{standby_url()};
  json r = standby.call_replication_stats();
  ASSERT_TRUE(r["replication"].is_object()) << r.dump(2);
  bool found = false;
  for (auto& [key, s] : r["replication"].items()) {
    if (s["application_name"] != "licht_cascade") continue;
    found = true;
    // Keyed by name and pid, so two cascades sharing a cluster_name could
    // not fold into one entry.
    EXPECT_NE(key.find("pid"), std::string::npos) << key;
    ASSERT_TRUE(s["replay_behind_bytes"].is_number())
        << "null on a cascading standby is the bug this guards: " << s.dump(2);
    EXPECT_GE(s["replay_behind_bytes"].get<long long>(), 0) << s.dump(2);
    EXPECT_EQ(s["state"], "streaming") << s.dump(2);
  }
  EXPECT_TRUE(found) << "the rig's cascade is not among the standby's senders: "
                     << r["replication"].dump(2);

  // And the cascade itself is a replica that sends nothing.
  PostgresMCPServer leaf{std::string(cascade)};
  json l = leaf.call_replication_stats();
  EXPECT_TRUE(l["replication"].is_object()) << l.dump(2);
  EXPECT_TRUE(l["replication"].empty()) << l["replication"].dump(2);
}

TEST(SessionRoleTest, ObservesTheReplicaSideOnAStandby) {
  if (standby_url().empty())
    GTEST_SKIP() << "no STANDBY_URL; run cpp/test/run-pooled-tests.sh";
  auto reg = pglicht::ConnectionRegistry::from_url(standby_url(), "pg-licht-test");
  Session s{reg.get("default")};
  EXPECT_STREQ(s.role(), "replica");
  EXPECT_TRUE(s.in_recovery());
}

// --- the statement ceiling ---

TEST_F(PostgresMCPServerTest, SessionAppliesTheConfiguredStatementTimeout) {
  // Transaction-scoped, like the read-only guard and for the same reason: a
  // transaction pooler discards session state but preserves this.
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  ASSERT_EQ(reg.get("default").statement_timeout_ms,
            pglicht::kDefaultStatementTimeoutMs);

  Session s{reg.get("default")};
  EXPECT_EQ(s.statement_timeout_ms(), pglicht::kDefaultStatementTimeoutMs);
  pqxx::result r = s.txn().exec("SHOW statement_timeout");
  EXPECT_EQ(r[0][0].as<std::string>(), "2min");
}

TEST_F(PostgresMCPServerTest, AZeroStatementTimeoutLeavesTheServerDefaultAlone) {
  // 0 must not be spelled as "0ms": setting it explicitly would override a
  // server that deliberately configures its own ceiling.
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  pglicht::ConnConfig cfg = reg.get("default");
  cfg.statement_timeout_ms = 0;

  Session s{cfg};
  EXPECT_EQ(s.statement_timeout_ms(), 0);
  pqxx::result r = s.txn().exec(
    "SELECT current_setting('statement_timeout') = boot_val "
    "  FROM pg_settings WHERE name = 'statement_timeout'");
  EXPECT_TRUE(r[0][0].as<bool>()) << "the session set a timeout it should not have";
}

TEST_F(PostgresMCPServerTest, AnExceededCeilingArrivesAsSqlstate57014) {
  // The whole reporting path turns on this code being readable. It is the
  // mirror image of the insufficient_privilege case fixed in 3.2.0, where
  // libpqxx leaves sqlstate() empty: here there is no dedicated exception
  // class, so it arrives as a plain sql_error that does carry its code.
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  Session s{reg.get("default"), 100};
  ASSERT_EQ(s.statement_timeout_ms(), 100);
  try {
    s.txn().exec("SELECT pg_sleep(3)");
    FAIL() << "expected the statement to be cancelled";
  } catch (const pqxx::sql_error& e) {
    EXPECT_EQ(e.sqlstate(), "57014") << e.what();
  }
}

TEST_F(PostgresMCPServerTest, AnExplicitTimeoutOverridesTheConnectionCeiling) {
  // explainQuery is the one caller that states how long it will wait.
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  Session s{reg.get("default"), 250};
  EXPECT_EQ(s.statement_timeout_ms(), 250);
  pqxx::result r = s.txn().exec("SHOW statement_timeout");
  EXPECT_EQ(r[0][0].as<std::string>(), "250ms");
}

TEST_F(PostgresMCPServerTest, RoleIsObservedFreshlyForEverySession) {
  // Nothing caches it: two sessions each ask. A cached role would go stale at
  // a failover, which is exactly when it would be read.
  auto reg = pglicht::ConnectionRegistry::from_url(test_url, "pg-licht-test");
  Session a{reg.get("default")};
  Session b{reg.get("default")};
  EXPECT_STREQ(a.role(), b.role());
  EXPECT_STREQ(a.role(), "primary");
}

// --- topology tools ---

namespace {

// A server built from an INI, so the topology tools run against a real
// registry. probe() only touches the *default* connection, so the extra
// sections may name anything: nothing ever connects to them.
class TopologyFixture : public PostgresMCPServerTest {
protected:
  // One INI section addressing `url`, plus whatever topology keys are wanted.
  static std::string section(const std::string& name, const std::string& url,
                             const std::string& extra) {
    std::string out = "[" + name + "]\n";
    std::istringstream in(url);
    std::string tok;
    while (in >> tok) {
      size_t eq = tok.find('=');
      if (eq != std::string::npos)
        out += tok.substr(0, eq) + " = " + tok.substr(eq + 1) + "\n";
    }
    return out + extra;
  }
  static std::string ini_with(const std::string& extra) {
    return section("default", test_url, extra);
  }
  // A connection that cannot be reached: port 1 refuses immediately.
  //
  // Immediately is the point -- this exercises the error path, not the timeout
  // path. For a host that never answers at all, use blackholed() below; the two
  // fail in different ways and only the second is bounded by connect_timeout.
  static std::string unreachable(const std::string& name) {
    return "[" + name + "]\nhost = 127.0.0.1\nport = 1\ndbname = nowhere\n";
  }
  // A connection whose packets go nowhere. 192.0.2.0/24 is TEST-NET-1
  // (RFC 5737): reserved for documentation, routed nowhere, so a SYN to it is
  // dropped rather than refused. That is the case a connect timeout exists
  // for, and the one a decommissioned or firewalled database presents.
  static std::string blackholed(const std::string& name, const std::string& extra) {
    return "[" + name + "]\nhost = 192.0.2.1\nport = 5432\ndbname = nowhere\n" + extra;
  }
  static std::string standby_url_or_empty() {
    const char* u = std::getenv("STANDBY_URL");
    return u ? std::string(u) : std::string();
  }
  static int count_severity(const json& findings, const char* sev) {
    int n = 0;
    for (const auto& f : findings) { if (f["severity"] == sev) n++; }
    return n;
  }
  static bool has_topic(const json& findings, const char* topic) {
    for (const auto& f : findings) { if (f["topic"] == topic) return true; }
    return false;
  }
};

std::unique_ptr<PostgresMCPServer> server_from(const std::string& body) {
  TempIni ini(body);
  return std::make_unique<PostgresMCPServer>(
      pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
}

}  // namespace

TEST_F(TopologyFixture, ListTopologyIndexesTheThreeAxes) {
  auto s = server_from(ini_with(
      "instance = pg-01\ngroup = prod\n"
      "[ro]\nhost = h9\nport = 5432\ndbname = ro\n"
      "instance = pg-02\nreplication_group = ha\ngroup = prod, reporting\n"));
  json t = s->call_topology();

  ASSERT_EQ(t["instances"].size(), 2u);
  EXPECT_EQ(t["instances"][0]["name"], "pg-01");
  EXPECT_EQ(t["instances"][0]["source"], "declared");
  EXPECT_EQ(t["instances"][0]["connections"][0], "default");

  ASSERT_EQ(t["replication_groups"].size(), 1u);
  EXPECT_EQ(t["replication_groups"][0]["name"], "ha");
  EXPECT_EQ(t["replication_groups"][0]["connections"].size(), 1u);

  // A group spans instances; "prod" holds both, in file order.
  ASSERT_EQ(t["groups"].size(), 2u);
  json prod;
  for (const auto& g : t["groups"]) if (g["name"] == "prod") prod = g;
  ASSERT_FALSE(prod.is_null());
  ASSERT_EQ(prod["connections"].size(), 2u);
  EXPECT_EQ(prod["connections"][0], "default");
  EXPECT_EQ(prod["connections"][1], "ro");

  EXPECT_TRUE(t["unlabelled"].empty());
}

TEST_F(TopologyFixture, ListTopologyNamesConnectionsWithNoLabelsAtAll) {
  auto s = server_from(ini_with("[lonely]\ndbname = lonely\n"));
  json t = s->call_topology();
  ASSERT_EQ(t["unlabelled"].size(), 2u);
  EXPECT_EQ(t["unlabelled"][0], "default");
  EXPECT_EQ(t["unlabelled"][1], "lonely");
  EXPECT_TRUE(t["instances"].empty());
}

TEST_F(TopologyFixture, ListTopologyReportsInferredInstancesAsSuch) {
  auto s = server_from(ini_with(
      "[a]\nhost = h1\nport = 5432\ndbname = a\n"
      "[b]\nhost = h1\nport = 5432\ndbname = b\n"));
  json t = s->call_topology();
  ASSERT_EQ(t["instances"].size(), 1u);
  EXPECT_EQ(t["instances"][0]["name"], "h1:5432");
  // Inferred is a hint for grouping output, not evidence of shared memory, so
  // the caller has to be able to tell the two apart.
  EXPECT_EQ(t["instances"][0]["source"], "inferred");
}

TEST_F(TopologyFixture, ListTopologyCarriesInstanceCapacity) {
  auto s = server_from(ini_with(
      "instance = pg-01\n"
      "[instance:pg-01]\nhost_ram_mb = 65536\nhost_vcpus = 16\n"));
  json t = s->call_topology();
  ASSERT_EQ(t["instances"].size(), 1u);
  EXPECT_EQ(t["instances"][0]["host_ram_mb"], 65536);
  EXPECT_EQ(t["instances"][0]["host_vcpus"], 16);
}

namespace {
std::vector<std::string> connection_names(const json& envelope) {
  std::vector<std::string> out;
  for (const auto& c : envelope["connections"]) out.push_back(c["name"].get<std::string>());
  return out;
}
}  // namespace

// A registry can hold hundreds of connections, and listConnections has no
// cursor: it answers with every one of them, about 400 bytes each. 'pattern'
// is how to ask for one without carrying the rest into the answer.
TEST_F(TopologyFixture, ListConnectionsNarrowsByPattern) {
  auto s = server_from(ini_with(
      "instance = pg-shop\nreplication_group = shop-ha\ngroup = fleet\n"
      "[billing]\nhost = h2\nport = 5432\ndbname = billing\n"
      "instance = pg-billing\ngroup = fleet\n"
      "[shop_replica]\nhost = h3\nport = 5432\ndbname = shop\n"
      "replication_group = shop-ha\n"));

  EXPECT_EQ(connection_names(s->call_connections()).size(), 3u);
  EXPECT_EQ(connection_names(s->call_connections("")).size(), 3u);

  // By connection name, and case-insensitively.
  EXPECT_EQ(connection_names(s->call_connections("billing")),
            (std::vector<std::string>{"billing"}));
  EXPECT_EQ(connection_names(s->call_connections("BILL")),
            (std::vector<std::string>{"billing"}));

  // By label, which is the half a name-only filter would miss: the group
  // holds two connections whose names share nothing.
  EXPECT_EQ(connection_names(s->call_connections("shop-ha")),
            (std::vector<std::string>{"default", "shop_replica"}));
  EXPECT_EQ(connection_names(s->call_connections("fleet")),
            (std::vector<std::string>{"default", "billing"}));
  // And by instance, the third label: "pg-" is in both instance names and in
  // no connection name, so only a match on the instance label finds them.
  EXPECT_EQ(connection_names(s->call_connections("pg-")),
            (std::vector<std::string>{"default", "billing"}));

  // Configuration, not a lookup that can fail: no match is an empty list.
  json none = s->call_connections("no-such-thing");
  EXPECT_TRUE(none["connections"].empty()) << none.dump(2);
  EXPECT_FALSE(none.contains("error"));
}

TEST_F(TopologyFixture, ListTopologyNarrowsByPattern) {
  auto s = server_from(ini_with(
      "instance = pg-shop\nreplication_group = shop-ha\ngroup = fleet\n"
      "[billing]\nhost = h2\nport = 5432\ndbname = billing\n"
      "instance = pg-billing\ngroup = fleet\n"
      "[lonely]\ndbname = lonely\n"));
  EXPECT_EQ(s->call_topology()["instances"].size(), 2u);

  // By topology name.
  json shop = s->call_topology("shop");
  ASSERT_EQ(shop["instances"].size(), 1u) << shop.dump(2);
  EXPECT_EQ(shop["instances"][0]["name"], "pg-shop");
  ASSERT_EQ(shop["replication_groups"].size(), 1u);
  EXPECT_EQ(shop["replication_groups"][0]["name"], "shop-ha");
  EXPECT_TRUE(shop["groups"].empty()) << shop["groups"].dump(2);
  EXPECT_TRUE(shop["unlabelled"].empty());

  // By member connection name: "where does billing live" keeps the instance
  // it belongs to and the group it is in, neither of which is called billing.
  json member = s->call_topology("billing");
  ASSERT_EQ(member["instances"].size(), 1u) << member.dump(2);
  EXPECT_EQ(member["instances"][0]["name"], "pg-billing");
  ASSERT_EQ(member["groups"].size(), 1u) << member["groups"].dump(2);
  EXPECT_EQ(member["groups"][0]["name"], "fleet");

  // An unlabelled connection is still findable by its own name.
  json lonely = s->call_topology("lonely");
  ASSERT_EQ(lonely["unlabelled"].size(), 1u) << lonely.dump(2);
  EXPECT_EQ(lonely["unlabelled"][0], "lonely");
  EXPECT_TRUE(lonely["instances"].empty());

  json none = s->call_topology("no-such-thing");
  EXPECT_TRUE(none["instances"].empty());
  EXPECT_TRUE(none["groups"].empty());
  EXPECT_TRUE(none["unlabelled"].empty());
}

TEST_F(TopologyFixture, ListConnectionsCarriesTopologyLabels) {
  auto s = server_from(ini_with(
      "instance = pg-01\nreplication_group = ha\ngroup = prod, billing\n"));
  json c = s->call_connections()["connections"];
  ASSERT_EQ(c.size(), 1u);
  EXPECT_EQ(c[0]["instance"], "pg-01");
  EXPECT_EQ(c[0]["instance_source"], "declared");
  EXPECT_EQ(c[0]["replication_group"], "ha");
  ASSERT_EQ(c[0]["groups"].size(), 2u);
  EXPECT_EQ(c[0]["groups"][0], "prod");
  // Role is observed, never configured, so it must not appear here.
  EXPECT_FALSE(c[0].contains("role"));
}

TEST_F(TopologyFixture, VerifyTopologyReportsWhatEachServerActuallyIs) {
  auto s = server_from(ini_with(""));
  json v = s->call_verify_topology();

  ASSERT_EQ(v["connections"].size(), 1u);
  const json& c = v["connections"][0];
  EXPECT_EQ(c["connection"], "default");
  EXPECT_EQ(c["role"], "primary");
  EXPECT_EQ(c["database"], test_dbname);
  // 64-bit: a system identifier does not survive JSON number precision, so it
  // must arrive as a string, like query_id.
  ASSERT_TRUE(c.contains("system_identifier")) << v.dump(2);
  EXPECT_TRUE(c["system_identifier"].is_string()) << v.dump(2);
  EXPECT_FALSE(c["system_identifier"].get<std::string>().empty());

  // Nothing is declared, so there is nothing to contradict.
  EXPECT_EQ(count_severity(v["findings"], "error"), 0) << v.dump(2);
}

TEST_F(TopologyFixture, VerifyTopologyAcceptsATrueInstanceDeclaration) {
  // Two names for the same server, declared as one instance: true by
  // construction, so no error may be raised.
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("twin", test_url, "instance = pg-01\n"));
  json v = s->call_verify_topology();
  EXPECT_EQ(count_severity(v["findings"], "error"), 0) << v.dump(2);
  EXPECT_EQ(v["connections"][0]["instance"], "pg-01");
}

namespace {
// The rig's PgBouncer host: 127.0.0.1 when the rig runs the suite itself, the
// rig's address when it is served to a client elsewhere (RIG_HOST, written as
// POOLER_HOST) -- the FreeBSD client against the Linux rig.
std::string pooler_host() {
  const char* h = std::getenv("POOLER_HOST");
  return h && *h ? h : "127.0.0.1";
}
}  // namespace

// One postmaster reached directly and through a pooler on its own machine
// reports two server addresses: inet_server_addr() behind PgBouncer is the
// pooler's hop, 127.0.0.1. Through 4.4 that read as two servers and a correct
// instance declaration was an error -- found on a lab declared exactly so.
TEST_F(TopologyFixture, VerifyTopologyKnowsOneServerReachedThroughItsPooler) {
  const char* alt = std::getenv("ALT_ADDR_URL");
  const char* pool = std::getenv("POOLER_PORT");
  if (!alt || !pool)
    GTEST_SKIP() << "no ALT_ADDR_URL: run cpp/test/run-pooled-tests.sh, and on FreeBSD first "
                    "ifconfig lo0 alias 127.0.0.2/32";
  const std::string pooled = "host=" + pooler_host() + " port=" + std::string(pool) +
                             " dbname=pglicht user=pglicht";
  auto s = server_from(section("direct", alt, "instance = pg-01\n") +
                       section("pooled", pooled, "instance = pg-01\n"));
  json v = s->call_verify_topology();
  ASSERT_EQ(v["connections"].size(), 2u) << v.dump(2);
  const json& d = v["connections"][0];
  const json& p = v["connections"][1];
  ASSERT_FALSE(d.contains("error")) << v.dump(2);
  ASSERT_FALSE(p.contains("error")) << v.dump(2);
  // The premise: the two report different addresses for one server.
  ASSERT_NE(d.value("server_addr", ""), p.value("server_addr", "")) << v.dump(2);
  // And the evidence that settles it is reported beside them.
  EXPECT_EQ(d["postmaster_start_time"], p["postmaster_start_time"]) << v.dump(2);
  EXPECT_FALSE(has_topic(v["findings"], "instance")) << v.dump(2);
}

TEST_F(TopologyFixture, VerifyTopologyFlagsALineageTheConfigDoesNotDeclare) {
  // Same server under two names, declared as two separate instances. They hold
  // the same data and neither declaration ties them together -- the case where
  // a sweep silently misses a server that carries real workload.
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("twin", test_url, "instance = pg-02\n"));
  json v = s->call_verify_topology();
  ASSERT_TRUE(has_topic(v["findings"], "system_identifier")) << v.dump(2);
}

// One primary under two names, declared a replication group. Through 4.4 this
// was the test for split brain, because it was the only way to make two
// "primaries" -- and so the check called one server listed twice split brain
// too. It is a configuration mistake, and says so.
TEST_F(TopologyFixture, VerifyTopologyKnowsOnePrimaryListedTwiceIsNotSplitBrain) {
  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("twin", test_url, "replication_group = ha\n"));
  json v = s->call_verify_topology();
  bool split = false, twice = false;
  for (const auto& f : v["findings"]) {
    if (f["topic"] != "replication_group") continue;
    const std::string d = f["detail"];
    if (f["severity"] == "error" && d.find("which is split brain") != std::string::npos)
      split = true;
    if (d.find("listed more than once") != std::string::npos) {
      twice = true;
      EXPECT_EQ(f["severity"], "warning");
      EXPECT_NE(d.find("default"), std::string::npos) << d;
      EXPECT_NE(d.find("twin"), std::string::npos) << d;
    }
  }
  EXPECT_FALSE(split) << v.dump(2);
  EXPECT_TRUE(twice) << v.dump(2);
}

// The real thing: a copy of the primary started as a primary of its own. Same
// system identifier, a different postmaster, both taking writes.
TEST_F(TopologyFixture, VerifyTopologyCallsTwoPrimariesSplitBrain) {
  const char* split_url = std::getenv("SPLIT_URL");
  if (!split_url) GTEST_SKIP() << "no SPLIT_URL; run cpp/test/run-pooled-tests.sh";
  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("rogue", split_url, "replication_group = ha\n"));
  json v = s->call_verify_topology();
  ASSERT_EQ(v["connections"][0]["system_identifier"], v["connections"][1]["system_identifier"])
    << v.dump(2);
  ASSERT_NE(v["connections"][0]["postmaster_start_time"],
            v["connections"][1]["postmaster_start_time"]) << v.dump(2);

  bool split = false;
  for (const auto& f : v["findings"]) {
    if (f["topic"] == "replication_group" && f["severity"] == "error" &&
        f["detail"].get<std::string>().find("split") != std::string::npos) {
      split = true;
      EXPECT_NE(f["detail"].get<std::string>().find("default"), std::string::npos);
      EXPECT_NE(f["detail"].get<std::string>().find("rogue"), std::string::npos);
    }
  }
  EXPECT_TRUE(split) << v.dump(2);
}

TEST_F(TopologyFixture, VerifyTopologySurvivesAnUnreachableMember) {
  // A partial answer during an incident beats an exception, so the sweep must
  // finish and say plainly what it could not reach.
  auto s = server_from(ini_with("") + unreachable("dead"));
  json v = s->call_verify_topology();

  ASSERT_EQ(v["connections"].size(), 2u);
  const json& dead = v["connections"][1];
  EXPECT_EQ(dead["connection"], "dead");
  ASSERT_TRUE(dead.contains("error")) << v.dump(2);
  EXPECT_FALSE(dead.contains("role"));
  // The reachable one is still fully reported.
  EXPECT_EQ(v["connections"][0]["role"], "primary");
  ASSERT_TRUE(has_topic(v["findings"], "reachability")) << v.dump(2);
  // The finding names the unreached member as unreached -- it once listed them
  // after "covers only what answered:", which reads as the opposite -- and it
  // has a name, as every other finding does.
  for (const auto& f : v["findings"]) {
    if (f["topic"] != "reachability") continue;
    EXPECT_EQ(f["name"], "1 of 2 connections unreached") << f.dump(2);
    const std::string d = f["detail"];
    EXPECT_EQ(d.rfind("could not connect to dead. ", 0), 0u) << d;
    EXPECT_NE(d.find("only against the 1 that answered"), std::string::npos) << d;
  }
}

TEST_F(TopologyFixture, VerifyTopologyReadsARealStandbyAsAReplica) {
  const std::string sb = standby_url_or_empty();
  if (sb.empty()) GTEST_SKIP() << "no STANDBY_URL; run cpp/test/run-pooled-tests.sh";

  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("replica", sb, "replication_group = ha\n"));
  json v = s->call_verify_topology();

  ASSERT_EQ(v["connections"].size(), 2u);
  EXPECT_EQ(v["connections"][0]["role"], "primary");
  EXPECT_EQ(v["connections"][1]["role"], "replica");
  // A physical replica carries its primary's identifier: that is what makes
  // the identifier a lineage rather than a postmaster.
  EXPECT_EQ(v["connections"][0]["system_identifier"],
            v["connections"][1]["system_identifier"]);
  // One primary, one lineage, correctly declared: nothing to report.
  EXPECT_EQ(count_severity(v["findings"], "error"), 0) << v.dump(2);
}

TEST_F(TopologyFixture, VerifyTopologyRejectsAStandbyDeclaredAsTheSameInstance) {
  const std::string sb = standby_url_or_empty();
  if (sb.empty()) GTEST_SKIP() << "no STANDBY_URL; run cpp/test/run-pooled-tests.sh";

  // Same identifier, different servers. They share WAL lineage, not memory, so
  // calling them one instance would license a contention claim that is false.
  auto s = server_from(ini_with("instance = wrong\n") +
                       section("replica", sb, "instance = wrong\n"));
  json v = s->call_verify_topology();

  bool flagged = false;
  for (const auto& f : v["findings"]) {
    if (f["topic"] == "instance" && f["severity"] == "error" &&
        f["detail"].get<std::string>().find("replication_group") != std::string::npos)
      flagged = true;
  }
  EXPECT_TRUE(flagged) << v.dump(2);
}

// --- dual-era protocol ---


TEST_F(PostgresMCPServerTest, TheSameCallDrivenBothWaysReturnsIdenticalContent) {
  // Through 3.2.1 this asserted that the two eras returned identical `content`.
  // 4.0.0 changes the carrier deliberately -- a client that negotiated
  // 2025-06-18 receives structuredContent and no text block -- so what has to
  // hold now is that the *payload* is the same either way, which is the claim
  // that actually mattered.
  json legacy = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                               {"params", {{"name", "listSchemas"},
                                           {"arguments", json::object()}}}});
  json modern = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                               {"params", {{"name", "listSchemas"},
                                           {"arguments", json::object()},
                                           {"_meta", modern_meta()}}}});
  auto payload_of = [](const json& r) {
    const json& res = r["result"];
    if (res.contains("structuredContent")) return res["structuredContent"];
    return json::parse(res["content"][0]["text"].get<std::string>());
  };
  EXPECT_EQ(payload_of(legacy), payload_of(modern));
}

TEST_F(PostgresMCPServerTest, EveryClientGetsATextBlockByDefault) {
  // 4.0.0 sent structuredContent *instead of* the text block to a client that
  // negotiated 2025-06-18, and a first-party client that advertises that
  // revision while reading `content` was left with nothing -- reported as "the
  // content was missing from the response object". A client can advertise a
  // revision it does not fully implement, and this server cannot tell.
  //
  // So the default is what the spec advises: both.
  json legacy = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                               {"params", {{"name", "listSchemas"},
                                           {"arguments", json::object()}}}});
  EXPECT_TRUE(legacy["result"].contains("content"));
  EXPECT_FALSE(legacy["result"].contains("structuredContent"))
      << "a pre-2025-06-18 client must not be sent a field its revision lacks";

  json modern = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                               {"params", {{"name", "listSchemas"},
                                           {"arguments", json::object()},
                                           {"_meta", modern_meta()}}}});
  EXPECT_TRUE(modern["result"].contains("structuredContent"));
  EXPECT_TRUE(modern["result"].contains("content"))
      << "the text block is what a client reading `content` needs to see";

  // Whichever it reads, it reads the same thing.
  EXPECT_EQ(modern["result"]["structuredContent"],
            json::parse(modern["result"]["content"][0]["text"].get<std::string>()));
}

TEST_F(PostgresMCPServerTest, StructuredContentStartsAtTheRevisionThatDefinedIt) {
  // 2025-03-26 brought annotations but not structuredContent, so a client
  // there must still get the text block. The boundary is the revision that
  // defined the feature, not "modern versus legacy".
  for (const auto& [proto, structured] :
       std::vector<std::pair<std::string, bool>>{{"2024-11-05", false},
                                                 {"2025-03-26", false},
                                                 {"2025-06-18", true},
                                                 {"2025-11-25", true}}) {
    PostgresMCPServer s(test_url);
    s.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                {"params", {{"protocolVersion", proto},
                            {"capabilities", json::object()},
                            {"clientInfo", {{"name", "t"}, {"version", "0"}}}}}});
    json r = s.call_rpc({{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/call"},
                         {"params", {{"name", "listSchemas"},
                                     {"arguments", json::object()}}}});
    EXPECT_EQ(r["result"].contains("structuredContent"), structured) << proto;
    // The text block goes to everyone by default, whatever the revision.
    EXPECT_TRUE(r["result"].contains("content")) << proto;
  }
}

TEST_F(PostgresMCPServerTest, TheTextBlockIsSerialisedCompactly) {
  // Indentation was 18-39% of the payload across real catalog reads, and no
  // consumer reads it -- they all parse the text as JSON.
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listTables"},
                                      {"arguments", {{"schema", "grocery"}}}}}});
  const std::string text = r["result"]["content"][0]["text"].get<std::string>();
  EXPECT_EQ(text.find("\n"), std::string::npos) << "text block is still pretty-printed";
  // Still valid JSON, and still the same payload.
  json reparsed;
  ASSERT_NO_THROW(reparsed = json::parse(text));
  EXPECT_TRUE(reparsed.is_object());
}

TEST_F(PostgresMCPServerTest, EveryToolPayloadIsAnObject) {
  // structuredContent may only be a JSON object. A tool returning a top-level
  // array or null is unrepresentable in the format modern clients receive, so
  // this is an invariant now rather than a coincidence. currentLocks and
  // listConnections were the two arrays; an empty result set was the null.
  for (const auto& [tool, args] : std::vector<std::pair<std::string, json>>{
           {"listConnections", json::object()},
           {"currentLocks", json::object()},
           {"listSchemas", json::object()},
           {"listEnums", {{"schema", "pg_catalog"}}},   // empty result set
           {"listTables", {{"schema", "grocery"}}}}) {
    json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                            {"params", {{"name", tool},
                                        {"arguments", args},
                                        {"_meta", modern_meta()}}}});
    ASSERT_TRUE(r["result"].contains("structuredContent")) << tool << r.dump(2);
    EXPECT_TRUE(r["result"]["structuredContent"].is_object())
        << tool << " returns a " << r["result"]["structuredContent"].type_name();
  }
}

TEST_F(PostgresMCPServerTest, ALegacyResponseIsUnchangedFrom311) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listSchemas"},
                                      {"arguments", json::object()}}}});
  // A legacy client keeps the text-block carrier and gains none of the
  // modern-only result fields. It does *not* get 3.1.1's bytes any more:
  // 4.0.0 compacted the serialisation and changed three payload shapes. That
  // is the release being a major, not a regression -- but the envelope claim
  // still has to hold, because a legacy client parses it.
  EXPECT_TRUE(r["result"].contains("content"));
  EXPECT_FALSE(r["result"].contains("resultType"));
  EXPECT_FALSE(r["result"].contains("_meta"));
}

TEST_F(PostgresMCPServerTest, AModernResponseCarriesResultTypeAndServerInfo) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listSchemas"},
                                      {"arguments", json::object()},
                                      {"_meta", modern_meta()}}}});
  EXPECT_EQ(r["result"]["resultType"], "complete");
  ASSERT_TRUE(r["result"]["_meta"].contains(kProtoSrvInfo)) << r.dump(2);
  EXPECT_EQ(r["result"]["_meta"][kProtoSrvInfo]["name"], "pg-licht-cpp");
}

TEST_F(PostgresMCPServerTest, ALegacyProgressTokenIsNotMistakenForAModernRequest) {
  // _meta is not new: progressToken has lived there since the legacy
  // revisions. Discriminating on _meta itself rather than on the specific
  // version key would reject a 3.1.1 client for using a legacy feature
  // correctly.
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listSchemas"},
                                      {"arguments", json::object()},
                                      {"_meta", {{"progressToken", 7}}}}}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_FALSE(r["result"]["isError"].get<bool>());
  EXPECT_FALSE(r["result"].contains("resultType"));   // still legacy
}

TEST_F(PostgresMCPServerTest, AModernRequestMissingClientCapabilitiesIsMalformed) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listSchemas"},
                                      {"arguments", json::object()},
                                      {"_meta", {{kProtoVersion, "2026-07-28"}}}}}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("clientCapabilities"),
            std::string::npos);
}

TEST_F(PostgresMCPServerTest, AnUnsupportedProtocolVersionIsRejectedWithWhatIsSupported) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                          {"params", {{"name", "listSchemas"},
                                      {"arguments", json::object()},
                                      {"_meta", modern_meta("1999-01-01")}}}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32022);
  ASSERT_TRUE(r["error"]["data"].contains("supported")) << r.dump(2);
  EXPECT_EQ(r["error"]["data"]["requested"], "1999-01-01");
  bool has_modern = false;
  for (const auto& v : r["error"]["data"]["supported"]) {
    if (v == "2026-07-28") has_modern = true;
  }
  EXPECT_TRUE(has_modern) << r.dump(2);
}

TEST_F(PostgresMCPServerTest, ServerDiscoverDescribesTheServerWithoutAHandshake) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "server/discover"},
                          {"params", {{"_meta", modern_meta()}}}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  const json& res = r["result"];
  EXPECT_EQ(res["resultType"], "complete");
  EXPECT_TRUE(res["capabilities"].contains("tools"));
  ASSERT_TRUE(res["supportedVersions"].is_array());
  EXPECT_GE(res["supportedVersions"].size(), 2u);

  // The instructions exist to say the things that otherwise live only inside
  // individual tool descriptions.
  const std::string ins = res["instructions"].get<std::string>();
  EXPECT_NE(ins.find("READ ONLY"), std::string::npos);
  EXPECT_NE(ins.find("explainQuery"), std::string::npos);
  EXPECT_NE(ins.find("connection"), std::string::npos);
  EXPECT_NE(ins.find("replication_group"), std::string::npos);
}

TEST_F(PostgresMCPServerTest, ModernClientsGetAnnotationsWithoutAHandshake) {
  // The stateless revision has no initialize, so annotations must be driven by
  // the per-request version rather than by anything negotiated.
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/list"},
                          {"params", {{"_meta", modern_meta()}}}});
  ASSERT_FALSE(r["result"]["tools"].empty()) << r.dump(2);
  EXPECT_TRUE(r["result"]["tools"][0].contains("annotations")) << r.dump(2);
  EXPECT_TRUE(r["result"]["tools"][0].contains("title"));
}

TEST_F(PostgresMCPServerTest, NotificationsInitializedRemainsALegacyNoOp) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"method", "notifications/initialized"},
                          {"params", json::object()}});
  EXPECT_TRUE(r.empty()) << r.dump(2);
}

TEST_F(PostgresMCPServerTest, InitializeEchoesTheNegotiatedVersionOverTheWire) {
  json r = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
                          {"params", {{"protocolVersion", "2025-06-18"}}}});
  EXPECT_EQ(r["result"]["protocolVersion"], "2025-06-18");
  // ...and from then on tools/list carries what that revision defines.
  json tools = srv->call_rpc({{"jsonrpc", "2.0"}, {"id", 2}, {"method", "tools/list"},
                              {"params", json::object()}});
  EXPECT_TRUE(tools["result"]["tools"][0].contains("title")) << tools.dump(2);
}

// --- fan-out dispatch ---

namespace {

json rpc_call(PostgresMCPServer& srv, const std::string& tool, json args) {
  return srv.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "tools/call"},
                       {"params", {{"name", tool}, {"arguments", args}}}});
}

// The tool payload, unwrapped from the MCP text content block.
// Era-aware: a modern client receives structuredContent and no text block, a
// legacy one receives the text block and nothing else. Tests that only care
// about the payload should not have to know which.
json rpc_payload(const json& response) {
  const json& r = response["result"];
  if (r.contains("structuredContent")) return r["structuredContent"];
  return json::parse(r["content"][0]["text"].get<std::string>());
}

}  // namespace

// An answer past what a client accepts was dropped whole, and the caller saw
// nothing -- not even that asking for less would have worked. The guard turns
// that into an error naming the arguments that narrow THIS tool, and leaves
// alone both a small answer and a tool's own error.
TEST_F(PostgresMCPServerTest, AnAnswerOverThePayloadLimitIsRefusedWithAWayToAskForLess) {
  PostgresMCPServer s(test_url);
  BudgetsFile tight("[payload]\nmax_kb = 1\n");
  s.set_budgets(pglicht::Budgets::load(tight.path));

  json big = rpc_payload(rpc_call(s, "serverSettings", {{"all", true}}));
  ASSERT_TRUE(big.contains("error")) << big.dump(2).substr(0, 400);
  EXPECT_NE(big["error"].get<std::string>().find("over the 1 KB"), std::string::npos) << big;
  // The hint names what serverSettings declares to narrow it...
  EXPECT_NE(big["hint"].get<std::string>().find("pattern"), std::string::npos) << big;
  EXPECT_GT(big["bytes"].get<long long>(), 1024);

  // ...and never a required argument, which names the object rather than
  // shrinking the answer.
  json parts = rpc_payload(rpc_call(s, "partitionDetails",
                                    {{"schema", "grocery"}, {"table", "events"}}));
  ASSERT_TRUE(parts.contains("error")) << parts.dump(2);
  EXPECT_NE(parts["hint"].get<std::string>().find("limit"), std::string::npos);
  EXPECT_EQ(parts["hint"].get<std::string>().find("table"), std::string::npos) << parts;

  // A tool's own error passes through untouched.
  json own = rpc_payload(rpc_call(s, "listTables", {{"schema", "no_such_schema_here"}}));
  EXPECT_NE(own["error"].get<std::string>().find("no such schema"), std::string::npos) << own;

  BudgetsFile off("[payload]\nmax_kb = 0\n");
  s.set_budgets(pglicht::Budgets::load(off.path));
  json whole = rpc_payload(rpc_call(s, "serverSettings", {{"all", true}}));
  EXPECT_FALSE(whole.contains("error")) << "max_kb = 0 must turn the guard off";

  // And off is the default: a server given no budgets.ini refuses nothing.
  PostgresMCPServer fresh(test_url);
  json dflt = rpc_payload(rpc_call(fresh, "serverSettings", {{"all", true}}));
  EXPECT_FALSE(dflt.contains("error")) << "the guard must be off unless configured";
}

TEST_F(PostgresMCPServerTest, SchemaWideListingsNarrowByPattern) {
  // Case-insensitive substring of the object's name, as on listRoles.
  json t = srv->call_tables("grocery", "USER");
  ASSERT_FALSE(t.empty()) << t.dump(2);
  for (auto& [k, v] : t.items()) {
    (void)v;
    EXPECT_NE(k.find("user"), std::string::npos) << k;
  }
  EXPECT_TRUE(srv->call_tables("grocery", "no_table_is_called_this").empty());
  EXPECT_LT(srv->call_list_table_stats("grocery", "orders").size(),
            srv->call_list_table_stats("grocery", "").size());
  EXPECT_LT(srv->call_list_table_sizes("grocery", "orders").size(),
            srv->call_list_table_sizes("grocery", "").size());
  EXPECT_TRUE(srv->call_sequences("grocery", "no_sequence_is_called_this").empty());
  json f = srv->call_functions("grocery", "user_count");
  ASSERT_FALSE(f.empty()) << f.dump(2);
  EXPECT_TRUE(srv->call_functions("grocery", "no_function_is_called_this").empty());
}

// "Contains" means contains. Through the first 4.4 build the SQL was ILIKE
// '%x%', where `_` matches any character: "user_" matched "users", and a CI
// run failed when "_42" matched every schema of a test whose process id held
// a 42. Underscores are in most PostgreSQL names, so they must be literal.
TEST_F(PostgresMCPServerTest, APatternIsALiteralSubstringNotAWildcard) {
  const std::string sch = "lit" + std::to_string(getpid());
  pqxx::connection c(test_url);
  {
    pqxx::work w(c);
    w.exec("CREATE SCHEMA " + sch);
    w.exec("CREATE TABLE " + sch + ".users (id int)");
    w.exec("CREATE TABLE " + sch + ".user_x (id int)");
    w.exec("CREATE TABLE " + sch + ".pct_100 (id int)");
    w.commit();
  }
  auto names = [](const json& r) {
    std::set<std::string> n;
    for (auto& [k, v] : r.items()) { (void)v; n.insert(k); }
    return n;
  };
  EXPECT_EQ(names(srv->call_tables(sch, "user_")), std::set<std::string>{"user_x"});
  EXPECT_EQ(names(srv->call_tables(sch, "USER_")), std::set<std::string>{"user_x"});
  EXPECT_TRUE(srv->call_tables(sch, "%").empty()) << "% must not match everything";
  EXPECT_EQ(names(srv->call_list_table_stats(sch, "t_1")), std::set<std::string>{"pct_100"});

  pqxx::nontransaction n(c);
  n.exec("DROP SCHEMA " + sch + " CASCADE");
}

// The invariant behind the payload guard. A refusal is only useful if the
// caller can do something about it, and a tool whose answer grows with the
// schema but declares nothing to narrow it turns the guard into a dead end.
// That is how 4.4 nearly shipped: listTables and listTableStats answered 194
// and 294 KB on a schema of 1,000 relations, with no argument to ask for less.
// So: build such a schema, call every schema-wide tool over the protocol under
// the real default limit, and fail on any refusal that names no way forward.
TEST_F(PostgresMCPServerTest, NoSchemaWideAnswerIsRefusedWithoutAWayToNarrowIt) {
  // No underscore before the pid: the narrowing below uses "_42", and a
  // pid starting with 42 would otherwise put it in every schema's name.
  const std::string sch = "wide" + std::to_string(getpid());
  pqxx::connection c(test_url);
  {
    pqxx::work w(c);
    w.exec("CREATE SCHEMA " + sch);
    // An identity column gives each table a sequence too; a function each
    // stands in for an extension installed into the schema.
    w.exec("DO $$ BEGIN FOR i IN 1..1000 LOOP "
           "EXECUTE format('CREATE TABLE " + sch + ".t_%s (id bigint GENERATED ALWAYS "
           "AS IDENTITY PRIMARY KEY, name text NOT NULL, created_at timestamptz)', i); "
           "EXECUTE format('CREATE FUNCTION " + sch + ".f_%s(a int) RETURNS int "
           "LANGUAGE sql IMMUTABLE AS ''SELECT a + 1''', i); END LOOP; END $$");
    // And a schema-per-tenant database, which the first version of this test
    // did not cover. Sized to cross the limit on purpose -- 300 schemas of
    // five tables with realistic names -- since one short table per schema
    // is ~90 bytes an entry and never reached it, which a mutation check
    // (listSchemas' pattern hidden, and the test still passing) found.
    w.exec("DO $$ BEGIN FOR i IN 1..300 LOOP "
           "EXECUTE format('CREATE SCHEMA " + sch + "_tenant_%s', i); "
           "FOR j IN 1..5 LOOP EXECUTE format('CREATE TABLE " + sch + "_tenant_%s."
           "customer_subscription_billing_history_archive_%s (id int)', i, j); END LOOP; "
           "END LOOP; END $$");
    w.commit();
  }
  // The guard is off by default, so this sets the value it was designed
  // around; the invariant is about what happens when an operator turns it on.
  PostgresMCPServer s(test_url);
  BudgetsFile limit("[payload]\nmax_kb = 96\n");
  s.set_budgets(pglicht::Budgets::load(limit.path));

  size_t called = 0, refused = 0;
  for (const auto& t : s.call_tools_list()) {
    const json& in = t["inputSchema"];
    const json req = in.value("required", json::array());
    // Everything whose answer can grow with the database: told only which
    // schema, told nothing at all, or told only a search term -- a broad one.
    json args;
    if (req == json::array({"schema"})) args = {{"schema", sch}};
    else if (req == json::array({"web_search"})) args = {{"web_search", "t"}};
    else if (req.empty()) args = json::object();
    else continue;
    const std::string name = t["name"];
    // A pooler answers about connections, not about a database's schema.
    if (t.value("description", "").find("Reads a PgBouncer admin console") != std::string::npos)
      continue;
    json resp = rpc_call(s, name, args);
    // explainQuery needs one of queryid or sql, which a schema cannot say is
    // required; called with neither it rightly refuses, and that is not this
    // test's subject.
    if (resp["result"].value("isError", false)) continue;
    json r = rpc_payload(resp);
    called++;
    if (!r.contains("error") || !r.contains("bytes")) continue;   // not the guard
    refused++;
    const std::string hint = r["hint"];
    EXPECT_EQ(hint.find("no argument that narrows"), std::string::npos)
        << name << " is refused on a 1,000-relation schema with no way to ask for less: "
        << hint;
    // And the way it names must actually work.
    if (in["properties"].contains("pattern")) {
      json narrowed_args = args;
      narrowed_args["pattern"] = "_42";
      json narrowed = rpc_payload(rpc_call(s, name, narrowed_args));
      EXPECT_FALSE(narrowed.contains("error")) << name << ": " << narrowed.dump().substr(0, 300);
    }
  }
  EXPECT_GE(called, 10u) << "the schema-wide tools were not found";
  EXPECT_GT(refused, 0u) << "nothing reached the limit, so this proved nothing";

  pqxx::nontransaction n(c);
  n.exec("DROP SCHEMA " + sch + " CASCADE");
  n.exec("DO $$ BEGIN FOR i IN 1..300 LOOP "
         "EXECUTE format('DROP SCHEMA " + sch + "_tenant_%s CASCADE', i); END LOOP; END $$");
}

// --- PgBouncer consoles: kind = pgbouncer ---

namespace {
// A connections-file section for the rig's PgBouncer console, or "" outside
// the rig. The console is PgBouncer's own listen port and database pgbouncer.
std::string pooler_section(const std::string& name, const std::string& extra = "") {
  const char* port = std::getenv("POOLER_PORT");
  const char* user = std::getenv("POOLER_USER");
  if (!port || !user) return "";
  return "[" + name + "]\nkind = pgbouncer\nhost = " + pooler_host() + "\nport = " + port +
         "\nuser = " + user + "\n" + extra;
}
}  // namespace

// Checked where the file is read, so a mistake names its section at startup
// instead of surfacing as a connect error on the first call.
TEST_F(TopologyFixture, APoolerSectionIsValidatedWhereItIsRead) {
  auto pooler = [](const std::string& extra) {
    return "[pool]\nkind = pgbouncer\nhost = 127.0.0.1\nport = 6432\n" + extra;
  };
  // Each refusal is matched by its message: a bare EXPECT_THROW passed on
  // whatever else in the section happened to be wrong. A refused section is
  // skipped rather than fatal since 4.5, so the refusal is read from
  // listConnections, where the section is listed as invalid with its reason,
  // while [default] beside it still loads.
  auto refused = [&](const std::string& body, const std::string& says) {
    auto s = server_from(ini_with("") + body);
    json c = s->call_connections("");
    ASSERT_EQ(c["connections"].size(), 1u) << c.dump(2);
    EXPECT_EQ(c["connections"][0]["name"], "default");
    ASSERT_TRUE(c.contains("invalid")) << "accepted:\n" << body;
    ASSERT_EQ(c["invalid"].size(), 1u) << c.dump(2);
    EXPECT_NE(c["invalid"][0]["error"].get<std::string>().find(says), std::string::npos)
      << "refused for another reason: " << c["invalid"][0].dump();
  };
  refused("[x]\nkind = pgpool\nhost = h\nport = 1\ndbname = x\n", "kind = pgpool is not known");
  // The kind decides which tools reach the connection; two would be decided
  // by whichever line came last.
  refused(pooler("kind = postgres\n"), "declares 'kind' more than once");
  // instance and replication_group describe PostgreSQL servers.
  refused(pooler("instance = pg-01\n"), "instance");
  refused(pooler("replication_group = ha\n"), "replication_group");
  // A different dbname is a database reached through the pooler, not the pooler.
  refused(pooler("dbname = app\n"), "dbname");

  // A console on :6432 and two databases reached through :6432 share host and
  // port: the databases are inferred to be one instance, the console is not.
  auto s = server_from(ini_with("") + pooler("group = poolers\n") +
                       "[a]\nhost = 127.0.0.1\nport = 6432\ndbname = a\n"
                       "[b]\nhost = 127.0.0.1\nport = 6432\ndbname = b\n");
  json conns = s->call_connections("");
  for (const auto& c : conns["connections"]) {
    if (c["name"] == "pool") {
      EXPECT_EQ(c["kind"], "pgbouncer");
      EXPECT_EQ(c["dbname"], "pgbouncer");
      EXPECT_FALSE(c.contains("instance")) << c.dump();
    } else {
      EXPECT_FALSE(c.contains("kind")) << "a database answers as it always has: " << c.dump();
    }
    if (c["name"] == "a") {
      EXPECT_EQ(c.value("instance", ""), "127.0.0.1:6432") << c.dump();
    }
  }
}

// One section that does not validate used to stop the server, and every other
// connection with it -- found when a PgBouncer console left with an instance
// key took a whole lab and an unrelated database offline. It is skipped now,
// and said so everywhere the operator would look.
TEST_F(TopologyFixture, AnInvalidSectionIsSkippedAndSaysWhy) {
  const std::string bad = "[broken]\nkind = pgbouncer\nhost = h\nport = 1\ninstance = pg-x\n";
  // Its instance section is claimed only by the skipped one: still not fatal.
  auto s = server_from(ini_with("") + bad + "[instance:pg-x]\nhost_ram_mb = 1024\n");

  json c = s->call_connections("");
  ASSERT_EQ(c["connections"].size(), 1u) << c.dump(2);
  ASSERT_EQ(c["invalid"].size(), 1u) << c.dump(2);
  EXPECT_EQ(c["invalid"][0]["name"], "broken");

  // The rest works.
  json ok = rpc_payload(rpc_call(*s, "listSchemas", json::object()));
  EXPECT_FALSE(ok.contains("error")) << ok.dump(2);

  // A call naming it gets the reason, not "unknown connection".
  json named = rpc_call(*s, "listSchemas", {{"connection", "broken"}});
  const std::string msg = named.dump();
  EXPECT_NE(msg.find("skipped when the connections file was loaded"), std::string::npos) << msg;
  EXPECT_NE(msg.find("instance"), std::string::npos) << msg;

  // verifyTopology lists it and raises it as a finding.
  json v = s->call_verify_topology();
  ASSERT_EQ(v["invalid"].size(), 1u) << v.dump(2);
  bool found = false;
  for (const auto& f : v["findings"])
    if (f["topic"] == "configuration" && f["name"] == "broken") found = true;
  EXPECT_TRUE(found) << v.dump(2);

  // A file with nothing usable still stops startup, naming why.
  try {
    server_from(bad);
    ADD_FAILURE() << "a file with no usable section was accepted";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("no usable connection section"), std::string::npos)
      << e.what();
  }
}

// --- Reloading the connections file without a restart ---

namespace {
// Rewrites a watched file and moves its modification time on, so the change is
// seen however coarse the filesystem's timestamps are.
void rewrite(const std::string& path, const std::string& body) {
  const auto before = std::filesystem::last_write_time(path);
  { std::ofstream out(path, std::ios::trunc); out << body; }
  std::filesystem::last_write_time(path, before + std::chrono::seconds(2));
}

void handshake(PostgresMCPServer& s) {
  s.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", "initialize"},
              {"params", {{"protocolVersion", "2025-06-18"}, {"capabilities", json::object()},
                          {"clientInfo", {{"name", "t"}, {"version", "0"}}}}}});
  s.call_rpc({{"jsonrpc", "2.0"}, {"method", "notifications/initialized"}});
}

size_t connection_count(PostgresMCPServer& s) {
  return rpc_payload(rpc_call(s, "listConnections", json::object()))["connections"].size();
}
}  // namespace

// An edit is live at the next request, and the client is told its lists
// changed -- they embed the configuration.
TEST_F(TopologyFixture, AnEditedConnectionsFileIsReloadedAtTheNextRequest) {
  TempIni ini(ini_with(""));
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), "");
  handshake(s);
  ASSERT_EQ(connection_count(s), 1u);

  rewrite(ini.path(), ini_with("") + unreachable("extra"));
  json listed = rpc_payload(rpc_call(s, "listConnections", json::object()));
  EXPECT_EQ(listed["connections"].size(), 2u) << listed.dump(2);
  std::set<std::string> told;
  for (const auto& n : s.last_notifications()) told.insert(n.value("method", ""));
  EXPECT_TRUE(told.count("notifications/tools/list_changed")) << "no tools/list_changed";
  EXPECT_TRUE(told.count("notifications/resources/list_changed")) << "no resources/list_changed";

  // Nothing changed since: no reload, no notification.
  rpc_call(s, "listConnections", json::object());
  EXPECT_TRUE(s.last_notifications().empty());

  // The capability that promises those notifications.
  json init = rpc1(s, "initialize", {{"protocolVersion", "2025-06-18"},
                                     {"capabilities", json::object()},
                                     {"clientInfo", {{"name", "t"}, {"version", "0"}}}});
  EXPECT_EQ(init["result"]["capabilities"]["tools"].value("listChanged", false), true);
  EXPECT_EQ(init["result"]["capabilities"]["resources"].value("listChanged", false), true);
}

// A file that fails as a whole -- here malformed -- leaves the running
// configuration in place and says so; the next good edit is loaded.
TEST_F(TopologyFixture, ABrokenEditKeepsThePreviousConfiguration) {
  TempIni ini(ini_with("") + unreachable("extra"));
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), "");

  rewrite(ini.path(), "[unterminated\nhost = h\n");
  json listed = rpc_payload(rpc_call(s, "listConnections", json::object()));
  EXPECT_EQ(listed["connections"].size(), 2u) << "the previous configuration was lost";
  ASSERT_TRUE(listed.contains("reload_error")) << listed.dump(2);
  EXPECT_NE(listed["reload_error"].get<std::string>().find("unterminated"), std::string::npos);
  json ok = rpc_payload(rpc_call(s, "listSchemas", json::object()));
  EXPECT_FALSE(ok.contains("error")) << "calls stopped working: " << ok.dump(2);
  bool flagged = false;
  const json verified = s.call_verify_topology();
  for (const auto& f : verified["findings"])
    if (f["topic"] == "configuration" && f["name"] == "reload") flagged = true;
  EXPECT_TRUE(flagged);

  rewrite(ini.path(), ini_with(""));
  listed = rpc_payload(rpc_call(s, "listConnections", json::object()));
  EXPECT_EQ(listed["connections"].size(), 1u) << listed.dump(2);
  EXPECT_FALSE(listed.contains("reload_error")) << listed.dump(2);
}

// A section that changed must not be answered on the connection opened under
// its old definition: the cache would otherwise hand it back.
TEST_F(TopologyFixture, AChangedSectionIsNotAnsweredOnItsOldConnection) {
  TempIni ini(ini_with(""));
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), "");
  json first = rpc_payload(rpc_call(s, "listSchemas", json::object()));
  ASSERT_FALSE(first.contains("error")) << first.dump(2);   // a cached connection now

  rewrite(ini.path(), "[default]\nhost = 127.0.0.1\nport = 1\ndbname = nowhere\n");
  json after = rpc_call(s, "listSchemas", json::object());
  EXPECT_TRUE(after["result"].value("isError", false))
    << "answered on the old connection: " << after.dump(2);
}

// SIGHUP reloads even when the file looks unchanged -- an editor that keeps
// the timestamp, a mount that does not update it.
TEST_F(TopologyFixture, ASighupReloadsAFileWhoseTimestampDidNotMove) {
  TempIni ini(ini_with("group = aaa\n"));
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), "");
  const auto stamp = std::filesystem::last_write_time(ini.path());
  { std::ofstream out(ini.path(), std::ios::trunc); out << ini_with("group = bbb\n"); }
  std::filesystem::last_write_time(ini.path(), stamp);   // same size, same inode, same time

  s.call_maybe_reload();
  EXPECT_EQ(rpc_payload(rpc_call(s, "listTopology", json::object()))["groups"][0]["name"], "aaa");
  PostgresMCPServer::request_reload();
  EXPECT_EQ(rpc_payload(rpc_call(s, "listTopology", json::object()))["groups"][0]["name"], "bbb");
}

// A client on the stateless revision never sends notifications/initialized;
// it must still hear that the lists changed, and tools/list -- which names
// connections -- is not cached for an hour.
TEST_F(TopologyFixture, AStatelessClientIsToldOfAReloadToo) {
  TempIni ini(ini_with(""));
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), "");
  auto modern = [&](const std::string& method) {
    return s.call_rpc({{"jsonrpc", "2.0"}, {"id", 1}, {"method", method},
                       {"params", {{"_meta", modern_meta()}}}});
  };
  json tl = modern("tools/list");
  ASSERT_TRUE(tl["result"].contains("ttlMs")) << tl.dump().substr(0, 300);
  EXPECT_LE(tl["result"]["ttlMs"].get<long long>(), 60000) << "tools/list cached past a reload";

  rewrite(ini.path(), ini_with("") + unreachable("extra"));
  modern("tools/list");
  std::set<std::string> told;
  for (const auto& n : s.last_notifications()) told.insert(n.value("method", ""));
  EXPECT_TRUE(told.count("notifications/tools/list_changed")) << "a stateless client was not told";
}

// A budgets file that disappears -- deleted, or mid-rename -- keeps the limits
// in force and does not hold back an edit to the connections file.
TEST_F(TopologyFixture, AMissingBudgetsFileDoesNotBlockAConnectionsReload) {
  TempIni ini(ini_with(""));
  auto budgets = std::make_unique<TempIni>("[payload]\nmax_kb = 0\n");
  const std::string bpath = budgets->path();
  PostgresMCPServer s(pglicht::ConnectionRegistry::from_ini(ini.path(), "pg-licht-test"));
  s.watch_config(ini.path(), bpath);
  budgets.reset();   // deleted
  rewrite(ini.path(), ini_with("") + unreachable("extra"));
  json listed = rpc_payload(rpc_call(s, "listConnections", json::object()));
  EXPECT_EQ(listed["connections"].size(), 2u) << listed.dump(2);
  EXPECT_FALSE(listed.contains("reload_error")) << listed.dump(2);
}

// The start time is compared as text across connections, so it must not
// depend on the session's TimeZone: one postmaster, two databases with
// different timezone settings, one instance -- no error. Set on the database
// rather than on a new role, which CI's password-authenticated containers
// would not let log in.
TEST_F(TopologyFixture, AnInstanceIsOneInstanceInEveryTimeZone) {
  std::string db;
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    db = n.query_value<std::string>("SELECT current_database()");
    // A zone that differs from the server's own, whatever that is: the rig
    // inherits the machine's, and a setting equal to it proves nothing.
    const std::string server_tz = n.query_value<std::string>("SHOW timezone");
    const std::string other = server_tz == "Asia/Kathmandu" ? "Pacific/Chatham" : "Asia/Kathmandu";
    n.exec("ALTER DATABASE " + c.quote_name(db) + " SET timezone = '" + other + "'");
  }
  // The same server and user, another database: the server's own zone.
  std::string elsewhere = std::regex_replace(test_url, std::regex("dbname=\\S+"), "dbname=postgres");
  if (elsewhere == test_url) {
    pqxx::connection c(test_url);
    pqxx::nontransaction(c).exec("ALTER DATABASE " + c.quote_name(db) + " RESET timezone");
    GTEST_SKIP() << "DATABASE_URL is not in key=value form; cannot name another database";
  }
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("other_db", elsewhere, "instance = pg-01\n"));
  json v = s->call_verify_topology();
  {
    pqxx::connection c(test_url);
    pqxx::nontransaction n(c);
    n.exec("ALTER DATABASE " + c.quote_name(db) + " RESET timezone");
  }
  ASSERT_EQ(v["connections"].size(), 2u) << v.dump(2);
  if (v["connections"][1].contains("error"))
    GTEST_SKIP() << "cannot reach the postgres database here: " << v["connections"][1]["error"];
  EXPECT_EQ(v["connections"][0]["postmaster_start_time"], v["connections"][1]["postmaster_start_time"])
    << v.dump(2);
  EXPECT_EQ(count_severity(v["findings"], "error"), 0) << v.dump(2);
}

// The console refuses BEGIN, which every database tool opens with, and a
// database has no SHOW POOLS: each side refuses the other's tools by name,
// before anything connects -- which is why an unreachable pooler will do here.
TEST_F(TopologyFixture, APoolerAndADatabaseRefuseEachOthersTools) {
  auto s = server_from(ini_with("group = both\ninstance = pg-01\n") +
                       "[pool]\nkind = pgbouncer\nhost = 127.0.0.1\nport = 1\ngroup = both\n");
  json db_on_pool = rpc_call(*s, "listTables", {{"connection", "pool"}, {"schema", "public"}});
  ASSERT_TRUE(db_on_pool.contains("error")) << db_on_pool.dump(2);
  EXPECT_EQ(db_on_pool["error"]["code"], -32602);
  EXPECT_NE(db_on_pool["error"]["message"].get<std::string>().find("PgBouncer console"),
            std::string::npos);

  json pool_on_db = rpc_call(*s, "poolerStatus", {{"connection", "default"}});
  ASSERT_TRUE(pool_on_db.contains("error")) << pool_on_db.dump(2);
  EXPECT_EQ(pool_on_db["error"]["code"], -32602);

  // Sweeps by instance or replication group describe PostgreSQL servers.
  json by_instance = rpc_call(*s, "poolerStatus", {{"instance", "pg-01"}});
  ASSERT_TRUE(by_instance.contains("error")) << by_instance.dump(2);
  EXPECT_EQ(by_instance["error"]["code"], -32602);
  EXPECT_NE(by_instance["error"]["message"].get<std::string>().find("group label"),
            std::string::npos) << by_instance.dump(2);

  // A group holding both skips the member of the other kind, and says so.
  json swept = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "both"}}));
  bool skipped_pool = false;
  for (const auto& k : swept.value("skipped", json::array()))
    if (k["connection"] == "pool") {
      skipped_pool = true;
      EXPECT_NE(k["reason"].get<std::string>().find("PgBouncer console"), std::string::npos);
    }
  EXPECT_TRUE(skipped_pool) << swept.dump(2);

  // And beneath dispatch: a pooler call on a database connection is refused
  // rather than sending SHOW to PostgreSQL, which would be another command.
  json direct = s->call_pooler_status();
  ASSERT_TRUE(direct.contains("error")) << direct.dump(2);
  EXPECT_NE(direct["error"].get<std::string>().find("not a PgBouncer console"),
            std::string::npos) << direct.dump(2);

  // A pooler has no role; a filter on one would skip every member as
  // "unknown" and answer with an empty sweep.
  json with_role = rpc_call(*s, "poolerStatus", {{"group", "both"}, {"role", "primary"}});
  ASSERT_TRUE(with_role.contains("error")) << with_role.dump(2);
  EXPECT_EQ(with_role["error"]["code"], -32602);

  // Resources are database documents: none is listed for the console, and
  // one asked for by URI is refused by name rather than as a failed BEGIN.
  json listed = rpc1(*s, "resources/list", json::object());
  for (const auto& r : listed["result"]["resources"])
    EXPECT_EQ(r["uri"].get<std::string>().find("pglicht://pool/"), std::string::npos) << r.dump();
  json read = rpc1(*s, "resources/read", {{"uri", "pglicht://pool/server/settings"}});
  ASSERT_TRUE(read.contains("error")) << read.dump(2);
  EXPECT_NE(read["error"]["message"].get<std::string>().find("PgBouncer console"),
            std::string::npos) << read.dump(2);

  // checkPrivileges counts what a database can offer, not the pooler tools.
  json p = s->call_check_privileges();
  EXPECT_EQ(p["tools"].get<size_t>(), s->call_tools_list().size() - 3) << p.dump(2);
}

// The console configured as a database: dbname = pgbouncer, no kind. libpqxx
// refuses it for its version, and that message named neither the console nor
// the fix -- found on a lab config written exactly so.
TEST_F(TopologyFixture, AConsoleConfiguredAsADatabaseIsNamedAsOne) {
  const char* port = std::getenv("POOLER_PORT");
  const char* user = std::getenv("POOLER_USER");
  if (!port || !user) GTEST_SKIP() << "no POOLER_PORT; run cpp/test/run-pooled-tests.sh";
  auto s = server_from(ini_with("") + "[console]\nhost = " + pooler_host() + "\nport = " + port +
                       "\ndbname = pgbouncer\nuser = " + user + "\n");

  json r = rpc_call(*s, "listSchemas", {{"connection", "console"}});
  ASSERT_TRUE(r.contains("result")) << r.dump(2);
  EXPECT_TRUE(r["result"].value("isError", false)) << r.dump(2);
  const std::string text = r["result"]["content"][0]["text"];
  EXPECT_NE(text.find("add kind = pgbouncer"), std::string::npos) << text;
  EXPECT_NE(text.find("almost certainly a PgBouncer admin console"), std::string::npos) << text;
  // libpqxx's own words stay, as the evidence.
  EXPECT_NE(text.find("Unsupported server version"), std::string::npos) << text;

  // verifyTopology reports it in place, with the same hint.
  json v = s->call_verify_topology();
  bool seen = false;
  for (const auto& c : v["connections"])
    if (c["connection"] == "console") {
      seen = true;
      EXPECT_NE(c.value("error", "").find("add kind = pgbouncer"), std::string::npos) << c.dump(2);
    }
  EXPECT_TRUE(seen) << v.dump(2);
}

// pooler = <console> names a console that survived validation, on a database
// section only. A route to nothing is skipped like any other invalid section.
TEST_F(TopologyFixture, APoolerRouteIsValidatedAgainstTheOtherSections) {
  const std::string console = "[pool]\nkind = pgbouncer\nhost = 127.0.0.1\nport = 6432\n";
  auto reason = [&](const std::string& body) -> std::string {
    auto s = server_from(ini_with("") + body);
    json c = s->call_connections("");
    return c.contains("invalid") ? c["invalid"].dump() : std::string{};
  };
  EXPECT_NE(reason("[p]\nhost = h\ndbname = d\npooler = nowhere\n").find("names no section"),
            std::string::npos);
  EXPECT_NE(reason("[p]\nhost = h\ndbname = d\npooler = default\n")
              .find("not one with kind = pgbouncer"), std::string::npos);
  EXPECT_NE(reason(console + "[p]\nhost = h\ndbname = d\npooler = pool\npooler = pool\n")
              .find("more than once"), std::string::npos);
  EXPECT_NE(reason("[pool]\nkind = pgbouncer\nhost = h\nport = 1\npooler = pool\n")
              .find("belongs on a database section"), std::string::npos);

  auto s = server_from(ini_with("") + console + "[p]\nhost = 127.0.0.1\nport = 6432\n"
                       "dbname = d\npooler = pool\n");
  const json listed = s->call_connections("");
  for (const auto& c : listed["connections"]) {
    if (c["name"] == "p") { EXPECT_EQ(c.value("pooler", ""), "pool") << c.dump(); }
  }
}

// The route, read from the console and checked against what answered. The
// rig's PgBouncer routes every name to its same-named database through '*',
// and licht_saturate to pglicht: an alias.
TEST_F(TopologyFixture, APooledConnectionIsCheckedAgainstItsRoute) {
  const char* alt = std::getenv("ALT_ADDR_URL");
  const char* port = std::getenv("POOLER_PORT");
  const std::string pool = pooler_section("pool");
  if (!alt || !port || pool.empty())
    GTEST_SKIP() << "no ALT_ADDR_URL or pooler: run cpp/test/run-pooled-tests.sh, and on "
                    "FreeBSD first ifconfig lo0 alias 127.0.0.2/32";
  const std::string via = "[pooled]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                          "\ndbname = pglicht\nuser = pglicht\ninstance = pg-01\n"
                          "pooler = pool\ngroup = g\n";
  const std::string alias = "[aliased]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                            "\ndbname = licht_saturate\nuser = pglicht\npooler = pool\n";
  const std::string lost = "[lost]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                           "\ndbname = no_such_route\nuser = pglicht\npooler = pool\n";
  auto s = server_from(section("direct", alt, "instance = pg-01\ngroup = g\n") + via +
                       alias + pool);

  json v = s->call_verify_topology();
  const json* pooled = nullptr;
  for (const auto& c : v["connections"]) if (c["connection"] == "pooled") pooled = &c;
  ASSERT_NE(pooled, nullptr) << v.dump(2);
  ASSERT_TRUE(pooled->contains("route")) << pooled->dump(2);
  EXPECT_TRUE((*pooled)["route"].value("found", false)) << pooled->dump(2);
  EXPECT_EQ((*pooled)["route"].value("backend_database", ""), "pglicht") << pooled->dump(2);
  EXPECT_EQ(count_severity(v["findings"], "error"), 0) << v.dump(2);
  bool same = false, aliased = false;
  for (const auto& f : v["findings"]) {
    const std::string d = f.value("detail", "");
    if (f["name"] == "pooled" && d.find("reaches the same database as direct") != std::string::npos)
      same = true;
    if (f["name"] == "aliased" && d.find("an alias") != std::string::npos) aliased = true;
  }
  EXPECT_TRUE(same) << v.dump(2);
  EXPECT_TRUE(aliased) << v.dump(2);

  // The pool in front of a database, asked by the database's name.
  json st = rpc_payload(rpc_call(*s, "poolerStatus", {{"connection", "aliased"}}));
  ASSERT_FALSE(st.contains("error")) << st.dump(2);
  EXPECT_EQ(st.value("pooler", ""), "pool") << st.dump(2);
  ASSERT_EQ(st["summary"].size(), 1u) << st.dump(2);
  EXPECT_EQ(st["summary"][0]["database"], "licht_saturate") << st.dump(2);

  // A per-database sweep answers that database once, and says why it skipped
  // the pooled twin.
  json swept = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "g"}}));
  ASSERT_EQ(swept["members"].size(), 1u) << swept.dump(2);
  EXPECT_EQ(swept["members"][0]["connection"], "direct");
  bool twin = false;
  for (const auto& k : swept.value("skipped", json::array()))
    if (k["connection"] == "pooled" &&
        k["reason"].get<std::string>().find("the same database as direct") != std::string::npos)
      twin = true;
  EXPECT_TRUE(twin) << swept.dump(2);

  // A route that forces another user keeps both: that user may see another
  // database's worth of rows, grants and objects.
  const std::string forced = "[forced]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                             "\ndbname = licht_forced\nuser = pglicht\ninstance = pg-01\n"
                             "pooler = pool\ngroup = f\n";
  auto fs = server_from(section("direct", alt, "instance = pg-01\ngroup = f\n") + forced + pool);
  json fsweep = rpc_call(*fs, "listSchemas", {{"group", "f"}});
  json fp = rpc_payload(fsweep);
  EXPECT_EQ(fp["members"].size(), 2u) << "a forced user was collapsed: " << fp.dump(2);

  // An inferred instance is only a shared host and port -- two names on one
  // PgBouncer port share it while the pooler may route them anywhere -- so it
  // never licenses the collapse. Neither section declares an instance here.
  const std::string inferred_pooled = "[ip]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                                      "\ndbname = licht_saturate\nuser = pglicht\npooler = pool\n"
                                      "group = i\n";
  const std::string inferred_other = "[io]\nhost = " + pooler_host() + "\nport = " + std::string(port) +
                                     "\ndbname = pglicht\nuser = pglicht\ngroup = i\n";
  auto is = server_from(ini_with("") + inferred_pooled + inferred_other + pool);
  json ip = rpc_payload(rpc_call(*is, "listSchemas", {{"group", "i"}}));
  EXPECT_EQ(ip["members"].size(), 2u) << "collapsed on an inferred instance: " << ip.dump(2);

  // A name with no entry of its own, behind a PgBouncer with a '*' fallback
  // (the rig's). SHOW DATABASES never lists the fallback, and lists the name
  // only while PgBouncer keeps the database it created for it -- which it may
  // drop after the failed login. Either way it must not be called unroutable:
  // through 4.5 it was an error saying there was no fallback, which the
  // console cannot know.
  auto l = server_from(ini_with("") + lost + pool);
  json lv = l->call_verify_topology();
  bool reported = false;
  for (const auto& c : lv["connections"]) {
    if (c["connection"] != "lost") continue;
    reported = true;
    EXPECT_TRUE(c.contains("error")) << c.dump(2);   // the database does not exist
    ASSERT_TRUE(c.contains("route")) << c.dump(2);
    if (c["route"].value("found", false)) {
      EXPECT_EQ(c["route"].value("backend_database", ""), "no_such_route") << c.dump(2);
    }
    EXPECT_FALSE(c["route"].contains("via_fallback")) << c.dump(2);
  }
  EXPECT_TRUE(reported) << lv.dump(2);
  for (const auto& f : lv["findings"]) {
    if (f["name"] != "lost" || f["topic"] != "pooler") continue;
    EXPECT_NE(f["severity"], "error") << "a route the console cannot see called an error: " << f.dump(2);
    EXPECT_EQ(f["detail"].get<std::string>().find("no '*' fallback"), std::string::npos) << f.dump(2);
  }

  // The same, where it does not depend on what PgBouncer still remembers: a
  // name nobody ever asked the pooler for, on a connection that works. The
  // section goes straight to the server -- which earns its own warning -- so
  // the console cannot have created an entry for template1, and through 4.5.1
  // this was, every time, the error that there was no fallback.
  const std::string direct_t1 =
      std::regex_replace(std::string(alt), std::regex(R"(\bdbname=\S+)"), "dbname=template1");
  ASSERT_NE(direct_t1.find("dbname=template1"), std::string::npos) << direct_t1;
  auto u = server_from(ini_with("") + section("unlisted", direct_t1, "pooler = pool\n") + pool);
  json uv = u->call_verify_topology();
  bool said = false;
  for (const auto& c : uv["connections"]) {
    if (c["connection"] != "unlisted") continue;
    EXPECT_FALSE(c.contains("error")) << c.dump(2);
    ASSERT_TRUE(c.contains("route")) << c.dump(2);
    EXPECT_FALSE(c["route"].value("found", true)) << c.dump(2);
  }
  for (const auto& f : uv["findings"]) {
    if (f["name"] != "unlisted" || f["topic"] != "pooler") continue;
    EXPECT_NE(f["severity"], "error") << f.dump(2);
    if (f["detail"].get<std::string>().find("lists no [databases] entry") != std::string::npos) {
      EXPECT_EQ(f["severity"], "info") << f.dump(2);
      said = true;
    }
  }
  EXPECT_TRUE(said) << "an unlisted name on a working connection was not reported: " << uv.dump(2);
}

// The console itself, in the rig: the answers are real, the stats user can
// read them, and a sweep of a group of poolers reports no role for them.
TEST_F(TopologyFixture, PoolerToolsReadTheConsole) {
  const std::string pool = pooler_section("pool", "group = poolers\n");
  if (pool.empty()) GTEST_SKIP() << "no POOLER_PORT; run cpp/test/run-pooled-tests.sh";
  auto s = server_from(ini_with("group = poolers\n") + pool);

  json st = rpc_payload(rpc_call(s.operator*(), "poolerStatus", {{"connection", "pool"}}));
  ASSERT_FALSE(st.contains("error")) << st.dump(2);
  EXPECT_EQ(st["version"].get<std::string>().rfind("PgBouncer ", 0), 0u) << st["version"];
  EXPECT_TRUE(st["summary"].is_array());
  EXPECT_TRUE(st["lists"].contains("pools")) << st["lists"].dump();

  json conns = rpc_payload(rpc_call(*s, "poolerConnections", {{"connection", "pool"}}));
  ASSERT_FALSE(conns.contains("error")) << conns.dump(2);
  EXPECT_TRUE(conns["clients_by_state"].is_object());
  // This very call is a client of the console.
  EXPECT_FALSE(conns["clients"].empty()) << conns.dump(2);

  json cfg = rpc_payload(rpc_call(*s, "poolerConfig", {{"connection", "pool"}}));
  ASSERT_FALSE(cfg.contains("error")) << cfg.dump(2);
  // The rig runs transaction pooling, which is not PgBouncer's default.
  ASSERT_TRUE(cfg["settings"].contains("pool_mode")) << cfg.dump(2);
  EXPECT_EQ(cfg["settings"]["pool_mode"]["value"], "transaction");
  json narrowed = rpc_payload(rpc_call(*s, "poolerConfig",
                                       {{"connection", "pool"}, {"pattern", "POOL_MODE"}}));
  EXPECT_EQ(narrowed["settings"].size(), 1u) << narrowed.dump(2);
  // unix_socket_mode is printed in decimal (511) and its default in octal
  // (0777): the same number, so not a change. And a setting with no default
  // is not a change either; it is kept under without_default with its value.
  EXPECT_FALSE(cfg["settings"].contains("unix_socket_mode")) << cfg["settings"].dump(2);
  EXPECT_FALSE(cfg["settings"].contains("conffile")) << cfg["settings"].dump(2);
  ASSERT_TRUE(cfg.contains("without_default")) << cfg.dump(2);
  EXPECT_TRUE(cfg["without_default"].contains("conffile")) << cfg["without_default"].dump(2);
  for (const auto& [k, e] : cfg["settings"].items())
    EXPECT_FALSE(e["default"].is_null()) << k << " has no default and was listed as a change";

  // With no connection named, a pooler tool reads the only console -- the
  // default connection is a database, and it used to be sent there.
  auto one = server_from(ini_with("") + pool);
  json by_default = rpc_payload(rpc_call(*one, "poolerConfig", json::object()));
  EXPECT_FALSE(by_default.contains("error")) << by_default.dump(2);
  EXPECT_TRUE(by_default.contains("settings")) << by_default.dump(2);
  for (const auto& t : one->call_tools_list()) {
    if (t["name"] == "poolerConfig") {
      EXPECT_NE(t["inputSchema"]["properties"]["connection"]["description"]
                  .get<std::string>().find("defaults to \"pool\""), std::string::npos)
        << t["inputSchema"].dump(2);
    }
  }
  // With two, it must be told which.
  auto two = server_from(ini_with("") + pool + pooler_section("pool2"));
  json unnamed = rpc_call(*two, "poolerConfig", json::object());
  ASSERT_TRUE(unnamed.contains("error")) << unnamed.dump(2);
  EXPECT_NE(unnamed["error"]["message"].get<std::string>().find("pool, pool2"),
            std::string::npos) << unnamed.dump(2);

  // A pattern matching nothing is an empty answer, not a PgBouncer without
  // defaults: whether it reports them is read before the pattern narrows.
  json none = rpc_payload(rpc_call(*s, "poolerConfig",
                                   {{"connection", "pool"}, {"pattern", "no_such_setting"}}));
  EXPECT_TRUE(none["settings"].empty()) << none.dump(2);
  EXPECT_FALSE(none.contains("note")) << none.dump(2);

  json swept = rpc_payload(rpc_call(*s, "poolerStatus", {{"group", "poolers"}}));
  ASSERT_EQ(swept["members"].size(), 1u) << swept.dump(2);
  EXPECT_EQ(swept["members"][0]["connection"], "pool");
  EXPECT_FALSE(swept["members"][0].contains("role")) << "a pooler has no role";
  ASSERT_EQ(swept["skipped"].size(), 1u) << swept.dump(2);
  EXPECT_EQ(swept["skipped"][0]["connection"], "default");
}

// The question poolerStatus exists for: is a client waiting for a server? The
// rig's licht_saturate database may open one server, so a second client queues.
TEST_F(TopologyFixture, PoolerStatusSeesAClientWaitingForAServer) {
  const std::string pool = pooler_section("pool");
  if (pool.empty()) GTEST_SKIP() << "no POOLER_PORT; run cpp/test/run-pooled-tests.sh";
  const std::string through = "host=" + pooler_host() + " port=" + std::string(std::getenv("POOLER_PORT")) +
                              " dbname=licht_saturate user=pglicht";
  std::mutex m;
  std::vector<std::string> failures;
  auto sleeper = [&]() {
    try {
      pqxx::connection c(through);
      pqxx::nontransaction n(c);
      n.exec("SELECT pg_sleep(4)");
    } catch (const std::exception& e) {
      std::lock_guard<std::mutex> g(m);
      failures.push_back(e.what());
    }
  };
  // Warm the pool first. With no server open yet both clients queue behind a
  // server still logging in, and PgBouncer reports that wait as zero -- seen
  // once in the rig -- so one client must hold a live server for the other's
  // wait to be the one measured.
  {
    pqxx::connection c(through);
    pqxx::nontransaction n(c);
    n.exec("SELECT 1");
  }
  std::thread a(sleeper), b(sleeper);
  // Polled rather than slept on: the second client queues only once both have
  // logged in, which takes as long as the machine does.
  auto s = server_from(ini_with("") + pool);
  json st;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  do {
    st = rpc_payload(rpc_call(*s, "poolerStatus",
                              {{"connection", "pool"}, {"database", "licht_saturate"}}));
    // Both, since the queue forms before its wait is measurable: the first
    // poll that sees a client waiting can read a wait of zero.
    if (!st.contains("error") && st["summary"].size() == 1 &&
        st["summary"][0].value("clients_waiting", 0LL) >= 1 &&
        st["summary"][0].value("longest_wait_s", 0.0) > 0.0)
      break;
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  } while (std::chrono::steady_clock::now() < deadline);
  a.join();
  b.join();
  for (const auto& f : failures) ADD_FAILURE() << "a client never reached the pool: " << f;
  ASSERT_FALSE(st.contains("error")) << st.dump(2);
  ASSERT_EQ(st["summary"].size(), 1u) << st.dump(2);
  const json& d = st["summary"][0];
  // The mode in effect, from SHOW POOLS: SHOW DATABASES has it NULL for a
  // database that inherits the global pool_mode, as licht_saturate does.
  EXPECT_EQ(d.value("pool_mode", json()), "transaction") << d.dump(2);
  EXPECT_EQ(d["pool_size"], 1) << d.dump(2);
  EXPECT_GE(d["clients_waiting"].get<long long>(), 1) << d.dump(2);
  EXPECT_TRUE(d["saturated"].get<bool>()) << d.dump(2);
  EXPECT_GT(d["longest_wait_s"].get<double>(), 0.0) << d.dump(2);
}

// What a client sent reaches the console unchecked, and json::dump() throws
// on invalid UTF-8: one bad application_name would fail the whole call.
TEST(PgBouncerConsole, InvalidUtf8BecomesAReplacementCharacter) {
  const std::string rep = "\xEF\xBF\xBD";
  EXPECT_EQ(pgbouncer::valid_utf8("psql"), "psql");
  EXPECT_EQ(pgbouncer::valid_utf8("caf\xC3\xA9 \xF0\x9F\x90\x98"), "caf\xC3\xA9 \xF0\x9F\x90\x98");
  EXPECT_EQ(pgbouncer::valid_utf8("a\xFF" "b"), "a" + rep + "b");
  EXPECT_EQ(pgbouncer::valid_utf8("\xC3"), rep) << "truncated sequence";
  EXPECT_EQ(pgbouncer::valid_utf8("\xC0\xAF"), rep + rep) << "overlong";
  EXPECT_EQ(pgbouncer::valid_utf8("\xED\xA0\x80"), rep + rep + rep) << "surrogate";
  EXPECT_EQ(pgbouncer::valid_utf8("\xF4\x90\x80\x80"), rep + rep + rep + rep) << "past U+10FFFF";
  EXPECT_NO_THROW(json(pgbouncer::valid_utf8("x\x80\xC3(")).dump());
}

// The console refuses SET, so no statement_timeout bounds a SHOW there: the
// deadline is kept on the client side. Proved against PostgreSQL, which will
// sleep on request -- a well-behaved rig pooler never keeps anyone waiting.
TEST(PgBouncerConsole, ACommandThatDoesNotAnswerIsCancelledAtTheDeadline) {
  const char* url = std::getenv("DATABASE_URL");
  if (!url) GTEST_SKIP() << "no DATABASE_URL";
  std::unique_ptr<PGconn, decltype(&PQfinish)> c(PQconnectdb(url), &PQfinish);
  ASSERT_EQ(PQstatus(c.get()), CONNECTION_OK) << PQerrorMessage(c.get());

  std::string why;
  bool dead = false;
  const auto t0 = std::chrono::steady_clock::now();
  json r = pgbouncer::exec(c.get(), "SELECT pg_sleep(5)", 300, why, dead);
  const auto took = std::chrono::steady_clock::now() - t0;
  EXPECT_LT(took, std::chrono::seconds(2)) << "the deadline did not hold";
  EXPECT_TRUE(dead);
  EXPECT_NE(why.find("300ms"), std::string::npos) << why;

  // An answer inside the deadline is rows, typed; a refusal is `why`, set.
  std::unique_ptr<PGconn, decltype(&PQfinish)> d(PQconnectdb(url), &PQfinish);
  why.clear(); dead = false;
  r = pgbouncer::exec(d.get(), "SELECT 1::int AS n, 2.5::numeric AS x, 3::numeric AS w", 5000, why, dead);
  EXPECT_TRUE(why.empty()) << why;
  ASSERT_EQ(r.size(), 1u) << r.dump();
  EXPECT_TRUE(r[0]["n"].is_number_integer());
  EXPECT_TRUE(r[0]["x"].is_number_float());
  EXPECT_TRUE(r[0]["w"].is_number_integer()) << "a whole numeric stays an integer";
  r = pgbouncer::exec(d.get(), "SELECT no_such_column", 5000, why, dead);
  EXPECT_FALSE(why.empty());
  EXPECT_FALSE(dead) << "a refused command leaves the connection usable";
}

// roleDependencies takes an argument called `role`, and dispatch read every
// `role` as the sweep filter: it was validated against "primary"/"replica" and
// refused before the tool saw it, so the tool could not be called AT ALL over
// the protocol -- for any value -- while tools/list advertised the argument as
// required. Found by driving every tool over a real MCP session; invisible to
// the suite because every other test reaches the query method directly.
TEST_F(PostgresMCPServerTest, AToolsOwnRoleArgumentReachesIt) {
  const std::string absent = "no_such_role_" + std::to_string(getpid());
  json r = rpc_call(*srv, "roleDependencies", {{"role", absent}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  json p = rpc_payload(r);
  EXPECT_EQ(p["role"], absent) << p.dump(2);
  EXPECT_FALSE(p["exists"].get<bool>());
  EXPECT_EQ(p["total"].get<int>(), 0);

  // And the published schema still describes the tool's argument rather than
  // the sweep filter, which is the half that made the conflict invisible.
  for (const auto& t : srv->call_tools_list()) {
    if (t.value("name", "") != "roleDependencies") continue;
    const auto& props = t["inputSchema"]["properties"];
    ASSERT_TRUE(props.contains("role")) << t.dump(2);
    EXPECT_EQ(props["role"]["description"], "role name to ask about");
  }
}

// The rule generalised: this server reads five names out of a tool call's
// arguments for its own purposes, and any of them would be swallowed the way
// `role` was. The predicate is asked per name, so the trap is disarmed for all
// five rather than for the one that sprang it.
TEST_F(PostgresMCPServerTest, ADeclaredArgumentBeatsEveryTargetSelector) {
  // The only collision that exists today, and the schema keeps the tool's
  // meaning rather than this server's.
  EXPECT_TRUE(PostgresMCPServer::tool_declares("roleDependencies", "role"));
  EXPECT_FALSE(PostgresMCPServer::tool_declares("roleDependencies", "connection"));

  // Nothing else collides, which is what makes this a guard rather than a fix:
  // if a tool later declares one of these, dispatch passes it through and the
  // published schema keeps the tool's description, with no code change.
  for (const auto& t : srv->call_tools_list()) {
    const std::string name = t.value("name", "");
    for (const char* sel : {"connection", "instance", "replication_group", "group", "role"}) {
      const bool declared = PostgresMCPServer::tool_declares(name, sel);
      if (!declared) continue;
      EXPECT_EQ(name, "roleDependencies")
          << name << " declares \"" << sel << "\"; that is allowed, but say so here "
          << "so the next reader knows it is deliberate";
      // Whatever declares it, the published schema must describe the TOOL's
      // argument: the selector's own text would document a different thing.
      const auto& prop = t["inputSchema"]["properties"][sel];
      EXPECT_EQ(prop["description"].get<std::string>().find("run against every"),
                std::string::npos) << name << "." << sel << ": " << prop.dump();
      EXPECT_EQ(prop["description"].get<std::string>().find("sweep only"),
                std::string::npos) << name << "." << sel << ": " << prop.dump();
    }
  }
}

// The preventive half: every tool, called the way a client calls it, with the
// arguments the reference examples already carry. Those are validated against
// each tool's input schema when the reference is generated, so this costs
// almost nothing and would have caught the defect above on the day it shipped.
// A tool may legitimately answer with an error here -- the examples name a
// fictional database -- but never with -32602, which means the server refused
// the arguments rather than the objects.
TEST_F(PostgresMCPServerTest, EveryToolAcceptsItsOwnDocumentedArguments) {
  std::ifstream in(PGLICHT_REFERENCE_EXAMPLES);
  ASSERT_TRUE(in) << PGLICHT_REFERENCE_EXAMPLES;
  json examples = json::parse(in);
  ASSERT_FALSE(examples["tools"].empty());

  // The pooler tools answer only on a kind = pgbouncer connection, so they
  // are called on the rig's console where there is one, and counted apart --
  // not as checked -- where there is not.
  std::unique_ptr<PostgresMCPServer> pooler;
  if (const char* port = std::getenv("POOLER_PORT"))
    if (const char* user = std::getenv("POOLER_USER"))
      pooler = server_from("[pool]\nkind = pgbouncer\nhost = " + pooler_host() + "\nport = " +
                           std::string(port) + "\nuser = " + user + "\n");

  size_t called = 0, pooler_unchecked = 0;
  for (const auto& t : srv->call_tools_list()) {
    const std::string name = t.value("name", "");
    auto ex = examples["tools"].find(name);
    if (ex == examples["tools"].end()) continue;
    json args = ex->value("arguments", json::object());
    // The target selectors name a connection this registry does not hold;
    // this test is about each tool's OWN arguments.
    for (const char* k : {"connection", "instance", "replication_group", "group"})
      args.erase(k);
    const bool pooler_tool = t.value("description", "").find(
                               "Reads a PgBouncer admin console") != std::string::npos;
    if (pooler_tool && !pooler) { pooler_unchecked++; continue; }
    json r = rpc_call(pooler_tool ? *pooler : *srv, name, args);
    called++;
    if (r.contains("error")) {
      EXPECT_NE(r["error"].value("code", 0), -32602)
          << name << " refused its own documented arguments: " << r["error"].dump();
    }
  }
  EXPECT_EQ(called + pooler_unchecked, srv->call_tools_list().size())
      << "a tool has no example in tools/reference/examples.json";
}

TEST_F(TopologyFixture, ASingleConnectionCallCarriesNoSweepEnvelope) {
  // The whole release rests on this: naming one connection must behave exactly
  // as it did in 3.1.1, envelope and all.
  auto s = server_from(ini_with("instance = pg-01\n"));
  json r = rpc_call(*s, "listSchemas", {{"connection", "default"}});
  ASSERT_FALSE(r["result"]["isError"].get<bool>()) << r.dump(2);
  json p = rpc_payload(r);
  EXPECT_FALSE(p.contains("members"));
  EXPECT_FALSE(p.contains("axis"));
}

TEST_F(TopologyFixture, InstanceSweepReturnsOneResultPerMember) {
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("twin", test_url, "instance = pg-01\n"));
  json p = rpc_payload(rpc_call(*s, "listSchemas", {{"instance", "pg-01"}}));

  EXPECT_EQ(p["axis"], "instance");
  EXPECT_EQ(p["name"], "pg-01");
  ASSERT_EQ(p["members"].size(), 2u);
  // File order, so a sweep is reproducible.
  EXPECT_EQ(p["members"][0]["connection"], "default");
  EXPECT_EQ(p["members"][1]["connection"], "twin");
  for (const auto& m : p["members"]) {
    EXPECT_EQ(m["role"], "primary") << m.dump(2);
    EXPECT_EQ(m["instance"], "pg-01");
    ASSERT_TRUE(m.contains("result")) << m.dump(2);
    EXPECT_FALSE(m.contains("error"));
  }
}

TEST_F(TopologyFixture, SweepingAnInstanceWideReadingAcrossDatabasesIsRefused) {
  // Eight databases on one postmaster would return the same rows eight times
  // with nothing in the payload to say so.
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("twin", test_url, "instance = pg-01\n"));
  json r = rpc_call(*s, "currentActivity", {{"instance", "pg-01"}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("instance-wide"),
            std::string::npos);
}

TEST_F(TopologyFixture, SweepingAByteIdenticalReadingAcrossReplicasIsRefused) {
  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("twin", test_url, "replication_group = ha\n"));
  json r = rpc_call(*s, "tableBloat", {{"replication_group", "ha"}, {"schema", "grocery"}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("byte-identical"),
            std::string::npos);
}

TEST_F(TopologyFixture, IndexToolsMaySweepAReplicationGroup) {
  // duplicateIndexes reports idx_scan, which is each server's own. This is the
  // case the release exists for, so it must not be refused.
  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("twin", test_url, "replication_group = ha\n"));
  json r = rpc_call(*s, "duplicateIndexes", {{"replication_group", "ha"}, {"schema", "grocery"}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(rpc_payload(r)["members"].size(), 2u);
}

// Every member of a replication group has its own WAL senders, a cascading
// standby included, so this is the sweep replicationStats exists for. The
// first scope row had it per_database and not per_server, which refused this
// with "byte-identical across a replication group" -- false for senders.
TEST_F(TopologyFixture, ReplicationStatsSweepsAReplicationGroupAndNotAnInstance) {
  auto ha = server_from(ini_with("replication_group = ha\n") +
                        section("twin", test_url, "replication_group = ha\n"));
  json r = rpc_call(*ha, "replicationStats", {{"replication_group", "ha"}});
  ASSERT_FALSE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(rpc_payload(r)["members"].size(), 2u);

  // pg_stat_replication and the origins are instance-wide, so asking every
  // database on one postmaster would repeat one answer.
  auto inst = server_from(ini_with("instance = pg-01\n") +
                          section("twin", test_url, "instance = pg-01\n"));
  json i = rpc_call(*inst, "replicationStats", {{"instance", "pg-01"}});
  ASSERT_TRUE(i.contains("error")) << i.dump(2);
  EXPECT_NE(i["error"]["message"].get<std::string>().find("instance-wide"),
            std::string::npos);
}

TEST_F(TopologyFixture, AGroupSweepCollapsesMembersThatWouldAnswerIdentically) {
  // A group may span instances, so it cannot be refused outright -- but two
  // databases on one postmaster answering an instance-wide question would
  // duplicate, and a caller reading two identical answers concludes agreement.
  auto s = server_from(ini_with("instance = pg-01\ngroup = prod\n") +
                       section("twin", test_url, "instance = pg-01\ngroup = prod\n"));
  json p = rpc_payload(rpc_call(*s, "currentActivity", {{"group", "prod"}}));

  EXPECT_EQ(p["members"].size(), 1u);
  ASSERT_TRUE(p.contains("skipped")) << p.dump(2);
  ASSERT_EQ(p["skipped"].size(), 1u);
  EXPECT_EQ(p["skipped"][0]["connection"], "twin");
  EXPECT_NE(p["skipped"][0]["reason"].get<std::string>().find("instance-wide"),
            std::string::npos);
}

TEST_F(TopologyFixture, AnUnreachableMemberDoesNotFailTheSweep) {
  auto s = server_from(ini_with("group = prod\n") +
                       "[dead]\nhost = 127.0.0.1\nport = 1\ndbname = nowhere\ngroup = prod\n");
  json p = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "prod"}}));

  ASSERT_EQ(p["members"].size(), 2u);
  EXPECT_TRUE(p["members"][0].contains("result"));
  ASSERT_TRUE(p["members"][1].contains("error")) << p.dump(2);
  // A member that never connected must not inherit the previous member's role.
  EXPECT_EQ(p["members"][1]["role"], "unknown");
}

TEST_F(TopologyFixture, ASweepBoundsTheConnectThatDoesTheWork) {
  // Until 3.2.1 the bounded connect reached only verifyTopology and the
  // optional role probe. The connection each member's tool actually opened
  // went through active_cfg() unbounded, so a blackholed member cost the
  // kernel's SYN-retry budget -- six retries, about 127 seconds, on a Linux
  // default -- and sweeps are sequential, so every such member added that to
  // the whole call.
  //
  // The bound is 5 seconds. The assertion is deliberately loose: what it has
  // to separate is "bounded" from "waiting on the kernel", and any figure
  // between the two settles that without turning a slow CI runner into a
  // failure.
  auto s = server_from(ini_with("group = prod\n") + blackholed("gone", "group = prod\n"));

  const auto start = std::chrono::steady_clock::now();
  json p = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "prod"}}));
  const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
      std::chrono::steady_clock::now() - start).count();

  ASSERT_EQ(p["members"].size(), 2u) << p.dump(2);
  EXPECT_TRUE(p["members"][0].contains("result")) << p.dump(2);
  ASSERT_TRUE(p["members"][1].contains("error")) << p.dump(2);
  EXPECT_LT(elapsed, 60) << "the sweep waited on the kernel rather than on "
                            "connect_timeout: " << elapsed << "s";
}

TEST_F(TopologyFixture, AnExceededCeilingIsReportedAsTheCeilingNotAnExecutionError) {
  // A ceiling reached and a query that failed call for opposite responses, and
  // PostgreSQL's own message does not distinguish them for the caller. 1ms is
  // below what any catalog read takes, so the tool's own query trips it -- the
  // read-only guard and set_config both run before it takes effect.
  auto s = server_from(ini_with("statement_timeout_ms = 1\n"));
  json r = rpc_call(*s, "listTables", {{"schema", "grocery"}});

  const std::string text = r["result"]["content"][0]["text"].get<std::string>();
  if (!r["result"]["isError"].get<bool>())
    GTEST_SKIP() << "the catalog read finished inside 1ms: " << text;

  json p = json::parse(text);
  ASSERT_TRUE(p.is_object()) << text;
  EXPECT_NE(p.value("error", "").find("statement_timeout"), std::string::npos) << text;
  EXPECT_EQ(p.value("timeout_ms", 0), 1) << text;
  // The hint has to name the knob, or the caller has no way to act on it.
  EXPECT_NE(p.value("hint", "").find("statement_timeout_ms"), std::string::npos) << text;
}

TEST_F(TopologyFixture, ASweepLeavesNoBoundedConfigBehindIt) {
  // The sweep swaps in a connection config carrying the bounded connect. If it
  // survived the call, the next single-connection call would silently inherit
  // it -- a bug that only shows up long after the call that caused it.
  auto s = server_from(ini_with("group = prod\n") +
                       section("twin", test_url, "group = prod\n"));
  rpc_payload(rpc_call(*s, "listSchemas", {{"group", "prod"}}));

  json r = rpc_call(*s, "listConnections", json::object());
  ASSERT_FALSE(r["result"]["isError"].get<bool>()) << r.dump(2);
  json p = rpc_payload(r);
  EXPECT_FALSE(p.contains("members")) << p.dump(2);
}

TEST_F(TopologyFixture, MoreThanOneTargetIsRejected) {
  auto s = server_from(ini_with("group = prod\n"));
  json r = rpc_call(*s, "listSchemas", {{"connection", "default"}, {"group", "prod"}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("connection"), std::string::npos);
  EXPECT_NE(r["error"]["message"].get<std::string>().find("group"), std::string::npos);
}

TEST_F(TopologyFixture, RoleAppliesOnlyAcrossServers) {
  auto s = server_from(ini_with("instance = pg-01\n") +
                       section("twin", test_url, "instance = pg-01\n"));
  json r = rpc_call(*s, "listSchemas", {{"instance", "pg-01"}, {"role", "primary"}});
  ASSERT_TRUE(r.contains("error")) << r.dump(2);
  EXPECT_EQ(r["error"]["code"], -32602);

  json bad = rpc_call(*s, "listSchemas", {{"group", "nope"}, {"role", "leader"}});
  ASSERT_TRUE(bad.contains("error")) << bad.dump(2);
  EXPECT_EQ(bad["error"]["code"], -32602);
}

TEST_F(TopologyFixture, TwoPrimariesAreSweptAndNamedRatherThanChosen) {
  auto s = server_from(ini_with("replication_group = ha\n") +
                       section("twin", test_url, "replication_group = ha\n"));
  json p = rpc_payload(rpc_call(*s, "duplicateIndexes",
                                {{"replication_group", "ha"}, {"role", "primary"}}));
  EXPECT_EQ(p["members"].size(), 2u);
  ASSERT_TRUE(p.contains("notes")) << p.dump(2);
  bool split = false;
  for (const auto& n : p["notes"]) {
    if (n.get<std::string>().find("split brain") != std::string::npos) split = true;
  }
  EXPECT_TRUE(split) << p.dump(2);
}

TEST_F(TopologyFixture, NoReplicaIsAFindingNotAnEmptyResult) {
  auto s = server_from(ini_with("replication_group = ha\n"));
  json p = rpc_payload(rpc_call(*s, "duplicateIndexes",
                                {{"replication_group", "ha"}, {"role", "replica"}}));
  EXPECT_TRUE(p["members"].empty());
  ASSERT_TRUE(p.contains("notes")) << p.dump(2);
  EXPECT_NE(p["notes"][0].get<std::string>().find("no member"), std::string::npos);
}

TEST_F(TopologyFixture, ExplainQueryAndRegistryToolsNeverSweep) {
  auto s = server_from(ini_with("group = prod\n"));
  for (const char* tool : {"explainQuery", "listTopology", "listConnections"}) {
    json r = rpc_call(*s, tool, {{"group", "prod"}});
    ASSERT_TRUE(r.contains("error")) << tool << ": " << r.dump(2);
    EXPECT_EQ(r["error"]["code"], -32602) << tool;
  }
}

TEST_F(TopologyFixture, AWideSweepNamesWhatItDropped) {
  // Silent truncation would read as "nothing else is affected".
  std::string ini = ini_with("group = wide\n");
  for (int i = 0; i < 40; i++)
    ini += section("c" + std::to_string(i), test_url, "group = wide\n");
  auto s = server_from(ini);

  json p = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "wide"}}));
  EXPECT_EQ(p["members"].size(), 32u);
  ASSERT_TRUE(p.contains("skipped")) << p.dump(2);
  EXPECT_EQ(p["skipped"].size(), 41u - 32u);
  EXPECT_NE(p["skipped"][0]["reason"].get<std::string>().find("cap"), std::string::npos);
}

TEST_F(TopologyFixture, AParallelSweepKeepsConfigurationOrder) {
  // Members run concurrently now, so the order they finish in is arbitrary.
  // The payload must still be in configuration order, or a reader comparing
  // two sweeps -- which is the entire point of sweeping -- would be comparing
  // different rows. Results go to fixed slots rather than being appended.
  std::string ini = ini_with("group = ordered\n");
  std::vector<std::string> expected{"default"};
  for (int i = 0; i < 12; i++) {
    const std::string n = "m" + std::to_string(i);
    ini += section(n, test_url, "group = ordered\n");
    expected.push_back(n);
  }
  auto s = server_from(ini);

  // Twice, because a race that reorders would not do it every time.
  for (int run = 0; run < 2; run++) {
    json p = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "ordered"}}));
    ASSERT_EQ(p["members"].size(), expected.size()) << p.dump(2);
    std::vector<std::string> got;
    for (const auto& m : p["members"]) got.push_back(m["connection"].get<std::string>());
    EXPECT_EQ(got, expected) << "run " << run << ": " << p.dump(2);
    // And every member actually answered, rather than one thread's result
    // landing in another's slot.
    for (const auto& m : p["members"])
      EXPECT_TRUE(m.contains("result")) << m.dump(2);
  }
}

TEST_F(TopologyFixture, AParallelSweepSurvivesAnUnreachableMember) {
  // One member that cannot be reached must not fail the sweep, and must not
  // take another member's slot with it.
  std::string ini = ini_with("group = mixed\n");
  ini += section("alive", test_url, "group = mixed\n");
  ini += "[dead]\nhost = 192.0.2.1\nport = 5432\ndbname = x\nuser = y\n"
         "group = mixed\nconnect_timeout = 1\n";
  ini += section("alive2", test_url, "group = mixed\n");
  auto s = server_from(ini);

  json p = rpc_payload(rpc_call(*s, "listSchemas", {{"group", "mixed"}}));
  ASSERT_EQ(p["members"].size(), 4u) << p.dump(2);
  EXPECT_EQ(p["members"][0]["connection"], "default");
  EXPECT_EQ(p["members"][2]["connection"], "dead");
  EXPECT_TRUE(p["members"][2].contains("error")) << p.dump(2);
  // The reachable members still answered.
  EXPECT_TRUE(p["members"][1].contains("result"));
  EXPECT_TRUE(p["members"][3].contains("result"));
}

TEST_F(TopologyFixture, UnknownTopologyNameFailsAtTheCallRatherThanSweepingNothing) {
  auto s = server_from(ini_with("group = prod\n"));
  json r = rpc_call(*s, "listSchemas", {{"group", "typo"}});
  ASSERT_FALSE(r["result"].is_null());
  EXPECT_TRUE(r["result"]["isError"].get<bool>()) << r.dump(2);
  EXPECT_NE(r["result"]["content"][0]["text"].get<std::string>().find("typo"),
            std::string::npos);
}

TEST_F(TopologyFixture, SweepArgumentsAreAdvertisedOnlyWhereTheyApply) {
  auto s = server_from(ini_with(""));
  json tools = s->call_tools_list();
  std::map<std::string, json> props;
  for (const auto& t : tools) props[t.value("name", "")] = t["inputSchema"]["properties"];

  // Instance-wide: no instance sweep offered, but a group may still span hosts.
  EXPECT_FALSE(props["currentActivity"].contains("instance"));
  EXPECT_TRUE(props["currentActivity"].contains("group"));
  // Byte-identical across replicas: no replication_group sweep, no role filter.
  EXPECT_FALSE(props["tableBloat"].contains("replication_group"));
  EXPECT_FALSE(props["tableBloat"].contains("role"));
  EXPECT_TRUE(props["tableBloat"].contains("instance"));
  // Per-server counters: both offered.
  EXPECT_TRUE(props["duplicateIndexes"].contains("replication_group"));
  EXPECT_TRUE(props["duplicateIndexes"].contains("role"));
  // Never sweeps.
  EXPECT_FALSE(props["explainQuery"].contains("group"));
  EXPECT_FALSE(props.count("listTopology") && props["listTopology"].contains("group"));
}

TEST_F(PostgresMCPServerTest, ListConnectionsOmitsTopologyWhenNoneIsConfigured) {
  // A DATABASE_URL deployment has one connection and no topology; the fields
  // must be absent rather than empty, so 3.1.1 output is unchanged.
  json c = srv->call_connections()["connections"];
  ASSERT_EQ(c.size(), 1u);
  EXPECT_FALSE(c[0].contains("instance"));
  EXPECT_FALSE(c[0].contains("replication_group"));
  EXPECT_FALSE(c[0].contains("groups"));
}

TEST_F(PostgresMCPServerTest, RegistryToolsTakeNoConnectionArgument) {
  // Neither reads a database, so neither has a target to be pointed at.
  json tools = srv->call_tools_list();
  int seen = 0;
  for (const auto& t : tools) {
    const std::string name = t.value("name", "");
    if (name != "listConnections" && name != "listTopology" &&
        name != "verifyTopology") continue;
    seen++;
    EXPECT_FALSE(t["inputSchema"]["properties"].contains("connection")) << name;
  }
  EXPECT_EQ(seen, 3);
}

TEST_F(PostgresMCPServerTest, EveryOtherToolTakesAConnectionArgument) {
  json tools = srv->call_tools_list();
  for (const auto& t : tools) {
    const std::string name = t.value("name", "");
    if (name == "listConnections" || name == "listTopology" ||
        name == "verifyTopology") continue;
    EXPECT_TRUE(t["inputSchema"]["properties"].contains("connection")) << name;
  }
}

TEST_F(PostgresMCPServerTest, ListConnectionsReportsDefaultWithoutSecrets) {
  json envelope = srv->call_connections();
  // 4.0.0: wrapped, for the same reason as currentLocks.
  ASSERT_TRUE(envelope.is_object());
  json result = envelope["connections"];
  ASSERT_TRUE(result.is_array());
  ASSERT_EQ(result.size(), 1u);
  EXPECT_EQ(result[0]["name"].get<std::string>(), "default");
  EXPECT_TRUE(result[0]["default"].get<bool>());
  EXPECT_FALSE(result[0].contains("password"));
}

// --- subscriptionStats -----------------------------------------------------
//
// These need a server that actually subscribes to something. The rig builds a
// separate cluster for it, and it has to be separate: logical replication
// between two databases of one cluster deadlocks, because CREATE SUBSCRIPTION
// waits for the slot it is creating, and slot creation waits for every
// transaction older than itself -- including the CREATE SUBSCRIPTION.

namespace {
std::string subscriber_url_or_empty() {
  const char* u = std::getenv("SUBSCRIBER_URL");
  return u ? std::string(u) : std::string();
}
}  // namespace

TEST_F(TopologyFixture, SubscriptionStatsReportsAWorkerAndItsSyncedTables) {
  const std::string sub = subscriber_url_or_empty();
  if (sub.empty()) GTEST_SKIP() << "no SUBSCRIBER_URL; run cpp/test/run-pooled-tests.sh";

  auto s = server_from(section("default", sub, ""));
  json r = s->call_subscription_stats();

  ASSERT_TRUE(r.contains("lr_sub")) << r.dump(2);
  const auto& sb = r["lr_sub"];

  // At least the apply worker. A parallel apply worker may or may not be up,
  // which is why this asserts a floor rather than a count.
  ASSERT_TRUE(sb["workers"].is_array());
  ASSERT_GE(sb["workers"].size(), 1u) << sb.dump(2);
  bool saw_apply = false;
  for (const auto& w : sb["workers"]) {
    EXPECT_TRUE(w.contains("pid"));
    EXPECT_TRUE(w.contains("msg_age_s"));
    // Measured, not assumed: received_lsn and latest_end_lsn track each other
    // rather than the publisher, so no byte-lag field is derived from them.
    EXPECT_FALSE(w.contains("apply_lag_bytes"))
        << "a subscriber cannot measure byte lag; replicationSlots can";
    if (w["worker_type"] == "apply") saw_apply = true;
  }
  EXPECT_TRUE(saw_apply) << sb.dump(2);

  // The rig publishes two tables and waits for both to reach 'r'.
  EXPECT_GE(sb["tables"]["total"].get<int>(), 2);
  EXPECT_EQ(sb["tables"]["total"], sb["tables"]["ready"])
      << "the rig waits for the initial sync before running the suite";
  EXPECT_TRUE(sb["tables"]["not_ready"].is_array());
  EXPECT_TRUE(sb["tables"]["not_ready"].empty())
      << "every table is ready, so the exceptional set must be empty";
}

TEST_F(TopologyFixture, SubscriptionStatsCarriesTheErrorCountersWhereTheyExist) {
  const std::string sub = subscriber_url_or_empty();
  if (sub.empty()) GTEST_SKIP() << "no SUBSCRIBER_URL; run cpp/test/run-pooled-tests.sh";

  auto s = server_from(section("default", sub, ""));
  json r = s->call_subscription_stats();
  ASSERT_TRUE(r.contains("lr_sub"));
  const auto& sb = r["lr_sub"];

  // pg_stat_subscription_stats is PostgreSQL 15. On 14, the supported floor,
  // the key is absent rather than null: "this server cannot answer" is not the
  // same statement as "no errors".
  if (pg_server_version_num(sub) < 150000) {
    EXPECT_FALSE(sb.contains("errors"))
        << "PG14 has no pg_stat_subscription_stats; the key must be omitted";
    return;
  }
  ASSERT_TRUE(sb.contains("errors")) << sb.dump(2);
  EXPECT_EQ(sb["errors"]["apply_error_count"], 0);
  EXPECT_EQ(sb["errors"]["sync_error_count"], 0);

  // PostgreSQL 19 renamed sync_error_count to sync_table_error_count and added
  // sync_seq_error_count. The old key stays on 19, with the table count, so a
  // caller written against 15 to 18 reads the same key; the new names are
  // only where the server has them.
  if (pg_server_version_num(sub) >= 190000) {
    ASSERT_TRUE(sb["errors"].contains("sync_table_error_count")) << sb.dump(2);
    EXPECT_EQ(sb["errors"]["sync_table_error_count"], sb["errors"]["sync_error_count"]);
    EXPECT_EQ(sb["errors"]["sync_seq_error_count"], 0);
  } else {
    EXPECT_FALSE(sb["errors"].contains("sync_table_error_count"));
    EXPECT_FALSE(sb["errors"].contains("sync_seq_error_count"));
  }

  // The seven conflict counters are PostgreSQL 18, update_deleted 19.
  if (pg_server_version_num(sub) >= 180000) {
    ASSERT_TRUE(sb["errors"].contains("conflicts")) << sb.dump(2);
    EXPECT_EQ(sb["errors"]["conflicts"]["insert_exists"], 0);
    EXPECT_EQ(sb["errors"]["conflicts"]["multiple_unique_conflicts"], 0);
    EXPECT_EQ(sb["errors"]["conflicts"].contains("update_deleted"),
              pg_server_version_num(sub) >= 190000) << sb.dump(2);
  } else {
    EXPECT_FALSE(sb["errors"].contains("conflicts"));
  }
}

TEST_F(PostgresMCPServerTest, SubscriptionStatsIsEmptyOnAServerThatSubscribesToNothing) {
  // The state of every developer machine, and the most likely regression: an
  // empty result must reach the caller as {}, not null and not an error. The
  // publisher side of the rig subscribes to nothing, and so does a plain dev
  // database.
  //
  // Asserted over the wire rather than on the query method, because that is
  // where it is true. JSONB_OBJECT_AGG over no rows is SQL NULL, every query
  // method here returns nlohmann's null for it, and handle_tool_call() is what
  // normalises null to {}. Testing the method directly would pin the wrong
  // layer and pass while the caller still saw null.
  json r = rpc_payload(rpc_call(*srv, "subscriptionStats", json::object()));
  EXPECT_TRUE(r.is_object()) << r.dump(2);
  EXPECT_TRUE(r.empty()) << r.dump(2);
}

TEST_F(TopologyFixture, ListSubscriptionsCarriesTheDeclaredFlagsButNeverTheConnInfo) {
  const std::string sub = subscriber_url_or_empty();
  if (sub.empty()) GTEST_SKIP() << "no SUBSCRIBER_URL; run cpp/test/run-pooled-tests.sh";

  auto s = server_from(section("default", sub, ""));
  json r = s->call_subscriptions();
  ASSERT_TRUE(r.contains("lr_sub")) << r.dump(2);
  const auto& sb = r["lr_sub"];

  EXPECT_EQ(sb["enabled"], true);
  EXPECT_EQ(sb["slot_name"], "lr_sub");
  EXPECT_TRUE(sb.contains("stream")) << "substream is PG14, the supported floor";

  const int v = pg_server_version_num(sub);
  EXPECT_EQ(sb.contains("disable_on_error"), v >= 150000);
  EXPECT_EQ(sb.contains("origin"),           v >= 160000);
  EXPECT_EQ(sb.contains("run_as_owner"),     v >= 160000);
  EXPECT_EQ(sb.contains("failover"),         v >= 170000);

  // pg_subscription revokes subconninfo from public and grants every other
  // column, so selecting it would break the tool for non-superusers as well as
  // leaking a password.
  for (const auto& [key, _] : sb.items())
    EXPECT_EQ(key.find("conninfo"), std::string::npos) << "leaked: " << key;
}

int main(int argc, char **argv) {
  if (!std::getenv("DATABASE_URL")) {
    std::cerr << "ERROR: DATABASE_URL environment variable is required to run tests.\n"
              << "  Example: DATABASE_URL=\"port=5555 dbname=pglitch\" " << argv[0] << "\n";
    return 1;
  }
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
