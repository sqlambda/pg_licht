#pragma once

#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include <sys/stat.h>

// Where a user's own files are looked for when nothing names them.
//
// On Unix, under $HOME: ~/.config/pg_licht/. On Windows, under %APPDATA%:
// %APPDATA%\pg_licht\, beside the %APPDATA%\postgresql\ where libpq keeps
// pgpass.conf. HOME is not normally set there.
namespace pglicht {

#ifdef _WIN32
inline constexpr const char* kUserBaseEnv = "APPDATA";
inline constexpr const char* kDefaultDirShown = "%APPDATA%\\pg_licht\\";
#else
inline constexpr const char* kUserBaseEnv = "HOME";
inline constexpr const char* kDefaultDirShown = "~/.config/pg_licht/";
#endif

// The default file of that name, given what kUserBaseEnv holds.
inline std::string default_file(const std::string& base, const std::string& name) {
#ifdef _WIN32
  return base + "\\pg_licht\\" + name;
#else
  return base + "/.config/pg_licht/" + name;
#endif
}

}  // namespace pglicht

// Connection configuration for pg-licht.
//
// A connection is either a libpq service name or an explicit set of libpq
// keywords. Both come from an INI file of named sections; DATABASE_URL remains
// supported and becomes the "default" connection when no file is present.
//
// Nothing here opens a connection: this is pure parsing and conninfo assembly.
// The server connects per tool call and closes afterwards (see Session in
// server.h), because the target deployment is PgBouncer in transaction mode,
// where session state does not survive between transactions.

namespace pglicht {

// How long any one statement may run before the server cancels it.
//
// Every tool but explainQuery ran unbounded until 3.2.1. Most of them are
// catalog reads that finish in milliseconds, but tableBloat and indexBloat
// call pgstattuple functions that read the whole relation, and bufferCacheContents
// scans every buffer in shared_buffers -- all three grow with the server rather
// than with the query, so the same call that is instant on a laptop runs for
// minutes on the machine it was written for. Unbounded is the wrong default
// there: a diagnostic tool that hangs is worse than one that says it gave up.
//
// Two minutes is chosen to be longer than any catalog read can plausibly take
// and shorter than an operator's patience during an incident. It is a ceiling,
// not a budget: nothing waits for it in the normal case. Raise it per
// connection with statement_timeout_ms when a deliberate pgstattuple scan of a
// large table is the point of the call, or set 0 to restore 3.2.0 behaviour.
inline constexpr int kDefaultStatementTimeoutMs = 120000;

// Capacity of the machine the server runs on.
//
// Total RAM and vCPU count are properties of the host, not of the cluster:
// PostgreSQL has no catalog for them, and a backend cannot read them portably
// (and would read the *client's* host anyway, which is the wrong machine).
// They therefore have to be injected by whoever knows -- the operator, via the
// connections file or the environment, or an agent that inspects the host over
// SSH and passes them as arguments to hostCapacity.
//
// Zero means "not configured" and is reported as such. Nothing here is ever
// guessed: a wrong RAM figure would silently invalidate every ratio derived
// from it.
struct HostCapacity {
  long long ram_mb = 0;
  // Memory the operating system holds outside the page cache and does not
  // give back on request: a ZFS ARC of a fixed size, huge pages reserved for
  // something else, another service on the machine. Counted in hostCapacity's
  // worst case, which without it left 8 GB of 32 out on a ZFS server.
  long long reserved_mb = 0;
  int vcpus = 0;
  std::string storage;   // free text, e.g. "nvme", "gp3", "spinning rust"
  std::string note;      // free text, e.g. "shared with the app server"
  std::string source;    // where the values came from, for the caller to judge

  bool configured() const {
    return ram_mb > 0 || reserved_mb > 0 || vcpus > 0 || !storage.empty() || !note.empty();
  }
};

// Topology labels attached to a connection.
//
// Three axes, deliberately separate:
//
//   instance           one postmaster. Members share shared_buffers, WAL,
//                      autovacuum workers, max_connections and disk. This is
//                      what PostgreSQL's glossary calls a *database cluster*:
//                      the databases a single instance manages.
//   replication_group  a primary and its replicas. Members hold the same data
//                      on different servers.
//   group              an arbitrary operator label -- environment, tier,
//                      region, team. Any number per connection.
//
// The word "cluster" is deliberately absent. PostgreSQL uses it for the first
// axis and RDS/Aurora for the second, so it means opposite things to the two
// people most likely to read this file.
//
// Only the first two license a claim: on one instance, one database's
// checkpoint storm is another's latency; on one replication group, two members
// disagreeing about the same object are both telling the truth. A group
// implies nothing at all.
//
// Role -- primary or replica -- is deliberately *not* here. It is observed per
// call via pg_is_in_recovery(), never declared: failover swaps it, and failover
// is exactly when this server gets used.

// One named connection.
struct ConnConfig {
  std::string name;
  std::string conninfo;   // assembled libpq conninfo string

  // What answers at the other end. "postgres" is a database, reached through
  // a READ ONLY transaction per call. "pgbouncer" is a PgBouncer admin
  // console, which is not PostgreSQL: it refuses BEGIN and SET outright, so
  // the pooler tools reach it on a path of their own, and every other tool
  // refuses such a connection rather than fail on its first statement.
  std::string kind = "postgres";
  bool is_pooler() const { return kind == "pgbouncer"; }

  // The PgBouncer console this database connection goes through, when the
  // section declares one (pooler = <section>). Nothing else in the file can say
  // that two sections are one database reached directly and through a pooler:
  // the pooled connection reports the pooler's own hop to PostgreSQL as its
  // server address. Declared, then checked by verifyTopology against the
  // console's [databases] routing -- never inferred.
  std::string pooler;

  // Non-secret fields echoed by listConnections. A password, if any, is parsed
  // into the conninfo but deliberately never retained here.
  std::string service;
  std::string host;
  std::string port;
  std::string dbname;
  std::string user;

  // Topology. Empty means "not a member of any".
  std::string instance;
  std::string instance_source;   // "declared" or "inferred"
  std::string replication_group;
  std::vector<std::string> groups;

  HostCapacity capacity;

  // statement_timeout for every transaction opened on this connection, in
  // milliseconds; 0 disables it. Per connection rather than global because the
  // ceiling that suits a catalog browsed over a WAN link is not the one that
  // suits a deliberate pgstattuple scan of a 500GB table.
  //
  // It is deliberately not part of conninfo: statement_timeout is a GUC, not a
  // libpq keyword, so libpq would reject the whole string, and the `options`
  // keyword that could carry it is rejected by PgBouncer. It is applied per
  // transaction instead, which is the scope a transaction pooler preserves.
  int statement_timeout_ms = kDefaultStatementTimeoutMs;
};

namespace detail {

inline std::string trim(const std::string& s) {
  size_t b = 0, e = s.size();
  while (b < e && std::isspace(static_cast<unsigned char>(s[b]))) b++;
  while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) e--;
  return s.substr(b, e - b);
}

// Quote a value for a libpq conninfo string. libpq splits on unquoted
// whitespace, so any value that is empty or contains whitespace must be
// single-quoted, and embedded quotes/backslashes escaped.
inline std::string quote_conninfo(const std::string& v) {
  bool needs_quotes = v.empty();
  for (char const c : v) {
    if (std::isspace(static_cast<unsigned char>(c)) || c == '\'' || c == '\\') {
      needs_quotes = true;
      break;
    }
  }
  if (!needs_quotes) return v;

  std::string out = "'";
  for (char const c : v) {
    if (c == '\'' || c == '\\') out += '\\';
    out += c;
  }
  return out + "'";
}

// Split a comma-separated list, rejecting an empty entry rather than dropping
// it. A trailing comma is a typo, and silently ignoring it would mean a group
// the operator believes exists but that no connection is a member of.
inline std::vector<std::string> split_list(const std::string& v,
                                           const std::string& where) {
  std::vector<std::string> out;
  size_t b = 0;
  while (true) {
    size_t const c = v.find(',', b);
    std::string const item = trim(c == std::string::npos ? v.substr(b)
                                                   : v.substr(b, c - b));
    if (item.empty())
      throw std::runtime_error(where + ": empty entry in the list \"" + v + "\"");
    if (std::find(out.begin(), out.end(), item) == out.end())
      out.push_back(item);
    if (c == std::string::npos) break;
    b = c + 1;
  }
  return out;
}

// Parse a strictly positive integer, or throw with the caller's context. Used
// for the host capacity keys, where a typo ("64GB" where megabytes are meant)
// must fail loudly at startup rather than silently produce ratios that are off
// by three orders of magnitude.
inline long long positive_int(const std::string& v, const std::string& where) {
  if (v.empty())
    throw std::runtime_error(where + ": expected a positive integer, got an empty value");
  for (char const c : v) {
    if (!std::isdigit(static_cast<unsigned char>(c)))
      throw std::runtime_error(where + ": expected a positive integer, got \"" + v + "\"");
  }
  try {
    long long const n = std::stoll(v);
    if (n <= 0)
      throw std::runtime_error(where + ": expected a positive integer, got \"" + v + "\"");
    return n;
  } catch (const std::out_of_range&) {
    throw std::runtime_error(where + ": value out of range: \"" + v + "\"");
  }
}

// Like positive_int, but 0 is a meaningful value rather than a mistake.
//
// Kept separate rather than adding a flag to positive_int: every existing
// caller describes a quantity where zero means "unset", and letting one of
// them accept 0 silently would turn a typo into a disabled feature.
inline long long non_negative_int(const std::string& v, const std::string& where) {
  if (v.empty())
    throw std::runtime_error(where + ": expected a non-negative integer, got an empty value");
  for (char const c : v) {
    if (!std::isdigit(static_cast<unsigned char>(c)))
      throw std::runtime_error(where + ": expected a non-negative integer, got \"" + v + "\"");
  }
  try {
    return std::stoll(v);
  } catch (const std::out_of_range&) {
    throw std::runtime_error(where + ": value out of range: \"" + v + "\"");
  }
}

// A statement_timeout in milliseconds, bounded by what PostgreSQL will take.
//
// The GUC is an int, so anything past INT_MAX is not a longer timeout but a
// different number: narrowing it silently would turn "wait essentially forever"
// into a few seconds, which is the one direction an operator must never be
// surprised in. 0 is passed through and means no ceiling.
inline int statement_timeout_ms(const std::string& v, const std::string& where) {
  const long long ms = non_negative_int(v, where);
  if (ms > 2147483647LL)
    throw std::runtime_error(
      where + ": " + v + "ms exceeds PostgreSQL's maximum statement_timeout "
      "(2147483647). Use 0 for no ceiling");
  return static_cast<int>(ms);
}

}  // namespace detail

// A set of named connections, plus which one is the default.
class ConnectionRegistry {
public:
  // Build a single "default" connection from a DATABASE_URL / conninfo string.
  // Used for the DATABASE_URL fallback and by the test fixture.
  static ConnectionRegistry from_url(const std::string& url,
                                     const std::string& app_name) {
    ConnectionRegistry reg;
    ConnConfig cfg;
    cfg.name = "default";
    // A URL (postgresql://...) is passed through untouched; libpq parses it.
    // application_name is appended only for keyword-style strings, where
    // appending is unambiguous.
    cfg.conninfo = url;
    if (url.rfind("postgres://", 0) != 0 && url.rfind("postgresql://", 0) != 0 &&
        url.find("application_name") == std::string::npos) {
      cfg.conninfo += " application_name=" + detail::quote_conninfo(app_name);
    }
    // Host capacity from the environment. Deliberately only on this path:
    // there is exactly one connection here, so there is no question which host
    // the variables describe. With a connections file each section declares
    // its own, since the sections may well live on different machines.
    cfg.capacity = capacity_from_env();
    cfg.statement_timeout_ms = statement_timeout_from_env();

    reg.order_.push_back("default");
    reg.conns_["default"] = cfg;
    reg.default_name_ = "default";
    return reg;
  }

  // Parse an INI file of named connection sections.
  static ConnectionRegistry from_ini(const std::string& path,
                                     const std::string& app_name) {
    // Sections may carry passwords, so apply the ~/.pgpass rule: refuse a file
    // that anyone other than the owner can read.
    struct stat st {};
    if (::stat(path.c_str(), &st) != 0)
      throw std::runtime_error("cannot read config file: " + path);
    // Not on Windows, as libpq does not test its password file there: "On
    // Win32, the directory is protected, so we don't have to check the file"
    // (fe-connect.c). Windows' stat could not answer in any case: it copies
    // the owner's bits to group and other, so the test would refuse every
    // file. The default file is in %APPDATA%, which the machine's other users
    // cannot read and its administrators can.
#ifndef _WIN32
    if (st.st_mode & 0077)
      throw std::runtime_error(
        "config file " + path + " is group/world accessible; "
        "it may contain credentials. Run: chmod 600 " + path);
#endif

    std::ifstream in(path);
    if (!in) throw std::runtime_error("cannot open config file: " + path);
    return from_ini_stream(in, path, app_name);
  }

  // The parser itself, from any stream: `path` only labels the messages. Split
  // from from_ini in 4.6 so text can be parsed without a file -- the fuzzer
  // feeds it bytes, and a test can hand it a string -- while the file rules
  // (the mode check above) stay on the one path that reads a file.
  static ConnectionRegistry from_ini_text(const std::string& text, const std::string& label,
                                          const std::string& app_name) {
    std::istringstream in(text);
    return from_ini_stream(in, label, app_name);
  }

  static ConnectionRegistry from_ini_stream(std::istream& in, const std::string& path,
                                            const std::string& app_name) {
    ConnectionRegistry reg;
    std::string line, section;
    std::map<std::string, std::vector<std::pair<std::string, std::string>>> raw;
    std::vector<std::string> sections;   // every section, in file order
    size_t lineno = 0;

    while (std::getline(in, line)) {
      lineno++;
      std::string t = detail::trim(line);
      if (t.empty() || t[0] == ';' || t[0] == '#') continue;

      if (t[0] == '[') {
        size_t const close = t.find(']');
        if (close == std::string::npos)
          throw std::runtime_error(path + ":" + std::to_string(lineno) +
                                   ": unterminated section header");
        section = detail::trim(t.substr(1, close - 1));
        if (section.empty())
          throw std::runtime_error(path + ":" + std::to_string(lineno) +
                                   ": empty section name");
        if (raw.find(section) != raw.end())
          throw std::runtime_error(path + ":" + std::to_string(lineno) +
                                   ": duplicate section [" + section + "]");
        raw[section];
        sections.push_back(section);
        continue;
      }

      size_t const eq = t.find('=');
      if (eq == std::string::npos)
        throw std::runtime_error(path + ":" + std::to_string(lineno) +
                                 ": expected key = value");
      if (section.empty())
        throw std::runtime_error(path + ":" + std::to_string(lineno) +
                                 ": key outside of any [section]");

      std::string key = detail::trim(t.substr(0, eq));
      std::string val = detail::trim(t.substr(eq + 1));

      // Strip an inline comment, but only when unquoted -- a password or an
      // options value may legitimately contain ; or #.
      if (!val.empty() && val.front() != '\'' && val.front() != '"') {
        size_t const c = val.find_first_of(";#");
        if (c != std::string::npos) val = detail::trim(val.substr(0, c));
      }
      if (val.size() >= 2 && (val.front() == '\'' || val.front() == '"') &&
          val.back() == val.front()) {
        val = val.substr(1, val.size() - 2);
      }

      std::transform(key.begin(), key.end(), key.begin(),
                     [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
      raw[section].emplace_back(key, val);
    }

    // Split the sections in two. A [instance:<name>] section is not a
    // connection: it declares capacity that the instance's members inherit.
    // It must stay out of order_, out of conns_ and out of default selection,
    // or an instance section written first in the file would silently become
    // the default connection.
    const std::string prefix = "instance:";
    for (const auto& sec : sections) {
      if (sec.rfind(prefix, 0) != 0) {
        reg.order_.push_back(sec);
        continue;
      }
      std::string const iname = detail::trim(sec.substr(prefix.size()));
      if (iname.empty())
        throw std::runtime_error(path + ": [" + sec + "] has an empty instance name");
      reg.instance_caps_[iname] = build_instance_capacity(iname, raw[sec], path);
    }

    if (reg.order_.empty())
      throw std::runtime_error(path + ": no connection sections defined");

    // A section that does not validate is skipped, not fatal. It used to stop
    // the whole server, so one mistyped section -- a PgBouncer console left
    // with an instance key -- took every other connection down with it, and a
    // server that never starts is harder to notice than one flagged section.
    // The skipped section and its reason stay visible: listConnections and
    // verifyTopology report it, and a call naming it gets the reason instead of
    // "unknown connection". What still stops startup is what is not one
    // section's: an unreadable file, a malformed line, a duplicate header, a
    // name reused across two axes -- and a file in which no section survives.
    std::vector<std::string> usable;
    for (const auto& name : reg.order_) {
      try {
        reg.conns_[name] = build(name, raw[name], app_name, path);
        usable.push_back(name);
      } catch (const std::exception& e) {
        reg.invalid_.push_back({name, e.what()});
        // An [instance:<name>] section claimed only by a skipped section is
        // not a typo, and must not turn a skipped section into a fatal one.
        for (const auto& [k, v] : raw[name])
          if (k == "instance") reg.claimed_by_invalid_.insert(v);
      }
    }
    // `pooler` names another section, so it is checked once every section is
    // built: it must be a console that survived validation. A route to nothing
    // is skipped like any other invalid section, with the reason.
    {
      std::vector<std::string> kept;
      for (const auto& name : usable) {
        const ConnConfig& c = reg.conns_.at(name);
        if (!c.pooler.empty()) {
          auto it = reg.conns_.find(c.pooler);
          std::string why;
          if (it == reg.conns_.end())
            why = "names no section, or one that was itself skipped";
          else if (!it->second.is_pooler())
            why = "names a database section, not one with kind = pgbouncer";
          if (!why.empty()) {
            reg.invalid_.push_back({name, path + ": [" + name + "] pooler = " +
                                          c.pooler + " " + why});
            if (!c.instance.empty()) reg.claimed_by_invalid_.insert(c.instance);
            reg.conns_.erase(name);
            continue;
          }
        }
        kept.push_back(name);
      }
      usable = kept;
    }
    reg.order_ = usable;
    if (reg.order_.empty()) {
      std::string why;
      for (const auto& [n, e] : reg.invalid_) why += "\n  " + e;
      throw std::runtime_error(path + ": no usable connection section" + why);
    }

    // "default" if present, else the first database section in file order: a
    // call that names no connection is a database question, and a PgBouncer
    // console listed first would refuse every one of them. Only a file with
    // nothing but poolers defaults to one.
    //
    // A [default] that was itself skipped stays the default, and a call naming
    // no connection gets its reason. Falling through to the next section would
    // send "the default" to some other database -- possibly production --
    // without a word, where through 4.4 the same file refused to start.
    bool default_skipped = false;
    for (const auto& [n, e] : reg.invalid_) if (n == "default") default_skipped = true;
    reg.default_name_ = reg.conns_.count("default") || default_skipped
                          ? std::string("default") : reg.order_.front();
    if (!reg.conns_.count("default") && !default_skipped)
      for (const auto& n : reg.order_)
        if (!reg.conns_.at(n).is_pooler()) { reg.default_name_ = n; break; }

    reg.resolve_topology(path);
    return reg;
  }

  const ConnConfig& get(const std::string& name) const {
    const std::string& key = name.empty() ? default_name_ : name;
    auto it = conns_.find(key);
    if (it == conns_.end()) {
      for (const auto& [n, e] : invalid_)
        if (n == key)
          throw std::runtime_error("connection \"" + key + "\" was skipped when the "
                                   "connections file was loaded, because its section "
                                   "is invalid: " + e);
      std::string known;
      for (const auto& n : order_) known += (known.empty() ? "" : ", ") + n;
      throw std::runtime_error("unknown connection \"" + name +
                               "\"; configured connections: " + known);
    }
    return it->second;
  }

  const std::vector<std::string>& names() const { return order_; }
  // Sections skipped at startup, each with the reason, in file order.
  const std::vector<std::pair<std::string, std::string>>& invalid() const { return invalid_; }
  const std::string& default_name() const { return default_name_; }

  // Topology indexes. Each maps a name to its members in config file order,
  // which is what makes a fan-out sweep deterministic.
  using Members = std::map<std::string, std::vector<std::string>>;
  const Members& instances() const { return instances_; }
  const Members& replication_groups() const { return replication_groups_; }
  const Members& groups() const { return groups_; }

  // Declared capacity for an instance, or an unconfigured value when the file
  // has no [instance:<name>] section for it.
  HostCapacity instance_capacity(const std::string& name) const {
    auto it = instance_caps_.find(name);
    return it == instance_caps_.end() ? HostCapacity{} : it->second;
  }

  // Members of one topology name, or a throw listing the configured ones --
  // the same treatment get() gives an unknown connection, so a typo fails at
  // the call rather than as a silently empty sweep.
  const std::vector<std::string>& members(const std::string& axis,
                                          const std::string& name) const {
    const Members& idx = axis == "instance"          ? instances_
                       : axis == "replication_group" ? replication_groups_
                                                     : groups_;
    auto it = idx.find(name);
    if (it == idx.end()) {
      std::string known;
      for (const auto& [k, _] : idx) known += (known.empty() ? "" : ", ") + k;
      throw std::runtime_error(
        "unknown " + axis + " \"" + name + "\"; configured " + axis + "s: " +
        (known.empty() ? "(none)" : known));
    }
    return it->second;
  }

  // PG_LICHT_HOST_RAM_MB / _VCPUS / _STORAGE / _NOTE, for the single-connection
  // form. Exposed for the test suite; from_url is its only caller.
  static HostCapacity capacity_from_env() {
    HostCapacity cap;
    auto env = [](const char* n) -> std::string {
      const char* v = std::getenv(n);
      return v ? detail::trim(v) : std::string{};
    };
    std::string const ram = env("PG_LICHT_HOST_RAM_MB");
    std::string const cpu = env("PG_LICHT_HOST_VCPUS");
    if (!ram.empty()) cap.ram_mb = detail::positive_int(ram, "PG_LICHT_HOST_RAM_MB");
    std::string const reserved = env("PG_LICHT_HOST_RESERVED_MB");
    if (!reserved.empty())
      cap.reserved_mb = detail::positive_int(reserved, "PG_LICHT_HOST_RESERVED_MB");
    if (!cpu.empty()) cap.vcpus = static_cast<int>(
                        detail::positive_int(cpu, "PG_LICHT_HOST_VCPUS"));
    cap.storage = env("PG_LICHT_HOST_STORAGE");
    cap.note    = env("PG_LICHT_HOST_NOTE");
    if (cap.configured()) cap.source = "environment";
    return cap;
  }

  // The statement ceiling for the single-connection path, where there is no
  // file to carry statement_timeout_ms. Same reasoning as capacity_from_env:
  // one connection, so there is no question which one the variable describes.
  static int statement_timeout_from_env() {
    const char* v = std::getenv("PG_LICHT_STATEMENT_TIMEOUT_MS");
    if (v == nullptr) return kDefaultStatementTimeoutMs;
    const std::string s = detail::trim(v);
    if (s.empty()) return kDefaultStatementTimeoutMs;
    return detail::statement_timeout_ms(s, "PG_LICHT_STATEMENT_TIMEOUT_MS");
  }

private:
  std::map<std::string, ConnConfig> conns_;
  std::vector<std::string> order_;
  std::string default_name_;
  Members instances_, replication_groups_, groups_;
  std::map<std::string, HostCapacity> instance_caps_;
  std::vector<std::pair<std::string, std::string>> invalid_;
  std::set<std::string> claimed_by_invalid_;

  // A reserved [instance:<name>] section carries capacity keys and nothing
  // else. Rejecting anything else here catches a connection section that was
  // accidentally given the reserved prefix, which would otherwise vanish from
  // the registry without a word.
  static HostCapacity build_instance_capacity(
      const std::string& iname,
      const std::vector<std::pair<std::string, std::string>>& kvs,
      const std::string& path) {
    HostCapacity cap;
    const std::string where = path + ": [instance:" + iname + "]";
    for (const auto& [key, val] : kvs) {
      if (key == "host_ram_mb")      cap.ram_mb = detail::positive_int(val, where + " host_ram_mb");
      else if (key == "host_reserved_mb")
        cap.reserved_mb = detail::positive_int(val, where + " host_reserved_mb");
      else if (key == "host_vcpus")  cap.vcpus = static_cast<int>(
                                       detail::positive_int(val, where + " host_vcpus"));
      else if (key == "host_storage") cap.storage = val;
      else if (key == "host_note")    cap.note = val;
      else
        throw std::runtime_error(
          where + ": unexpected key '" + key + "'. An instance section carries "
          "host capacity only (host_ram_mb, host_reserved_mb, host_vcpus, host_storage, "
          "host_note); connection keys belong in a connection section");
    }
    if (cap.configured()) cap.source = "instance section";
    return cap;
  }

  // Everything that can only be decided once every connection is parsed:
  // capacity inheritance, instance inference, the membership indexes, and the
  // cross-axis name check.
  void resolve_topology(const std::string& path) {
    inherit_instance_capacity(path);
    infer_instances();
    build_indexes();
    reject_cross_axis_names(path);
  }

  void inherit_instance_capacity(const std::string& path) {
    for (const auto& name : order_) {
      ConnConfig& c = conns_[name];
      if (c.instance.empty()) continue;
      auto it = instance_caps_.find(c.instance);
      if (it == instance_caps_.end()) continue;
      const HostCapacity& from = it->second;

      const bool declared_own = c.capacity.configured();
      bool inherited = false;
      if (c.capacity.ram_mb == 0 && from.ram_mb > 0) { c.capacity.ram_mb = from.ram_mb; inherited = true; }
      if (c.capacity.reserved_mb == 0 && from.reserved_mb > 0) { c.capacity.reserved_mb = from.reserved_mb; inherited = true; }
      if (c.capacity.vcpus == 0 && from.vcpus > 0)   { c.capacity.vcpus = from.vcpus;   inherited = true; }
      if (c.capacity.storage.empty() && !from.storage.empty()) { c.capacity.storage = from.storage; inherited = true; }
      if (c.capacity.note.empty() && !from.note.empty())       { c.capacity.note = from.note;       inherited = true; }
      if (inherited)
        c.capacity.source = declared_own ? "config file + instance section"
                                         : "instance section";
    }

    // An instance section nobody claims is a typo in one name or the other,
    // and the symptom -- capacity silently missing from every ratio -- is
    // exactly what the loud parsing elsewhere in this file exists to prevent.
    for (const auto& [iname, cap] : instance_caps_) {
      (void)cap;
      bool claimed = false;
      for (const auto& name : order_)
        if (conns_.at(name).instance == iname) { claimed = true; break; }
      if (!claimed && !claimed_by_invalid_.count(iname))
        throw std::runtime_error(
          path + ": [instance:" + iname + "] is declared but no connection sets "
          "instance = " + iname);
    }
  }

  // Infer an instance from an identical host *and* port. Port matters: many
  // instances can run on one server as long as their ports differ, so a host
  // alone is not evidence.
  //
  // Never inferred for a service= connection: the service file is deliberately
  // not expanded (it may hold a password), so host and port are unknown here.
  // Never inferred from a single connection either -- one endpoint shared with
  // nobody says nothing about anything.
  //
  // The result is advisory. Behind a pooler one host:port can front several
  // instances and one instance can be reachable through several pooler ports,
  // so an inferred instance groups output but never licenses a contention
  // claim; only verifyTopology settles that.
  void infer_instances() {
    std::map<std::string, std::vector<std::string>> by_endpoint;
    for (const auto& name : order_) {
      const ConnConfig& c = conns_.at(name);
      if (!c.instance.empty() || !c.service.empty()) continue;
      // A pooler console on :6432 and a database reached *through* :6432
      // share host and port, and would otherwise be read as one server.
      if (c.is_pooler()) continue;
      if (c.host.empty() || c.port.empty()) continue;
      by_endpoint[c.host + ":" + c.port].push_back(name);
    }
    for (const auto& [endpoint, members] : by_endpoint) {
      if (members.size() < 2) continue;
      // A declared instance that happens to be named "host:port" is not this
      // one. Joining them would assert shared memory on no evidence.
      bool taken = false;
      for (const auto& name : order_)
        if (conns_.at(name).instance == endpoint) { taken = true; break; }
      if (taken) continue;
      for (const auto& n : members) {
        conns_[n].instance = endpoint;
        conns_[n].instance_source = "inferred";
      }
    }
  }

  void build_indexes() {
    for (const auto& name : order_) {
      const ConnConfig& c = conns_.at(name);
      if (!c.instance.empty())          instances_[c.instance].push_back(name);
      if (!c.replication_group.empty()) replication_groups_[c.replication_group].push_back(name);
      for (const auto& g : c.groups)    groups_[g].push_back(name);
    }
  }

  // One name may not label two different axes. An agent that passed the right
  // name to the wrong argument would otherwise get a different set of
  // databases back with nothing in the payload to say so.
  void reject_cross_axis_names(const std::string& path) const {
    const std::pair<const Members*, const char*> axes[] = {
      {&instances_, "instance"},
      {&replication_groups_, "replication_group"},
      {&groups_, "group"},
    };
    for (size_t i = 0; i < 3; i++) {
      for (size_t j = i + 1; j < 3; j++) {
        for (const auto& [name, members] : *axes[i].first) {
          (void)members;
          if (axes[j].first->count(name))
            throw std::runtime_error(
              path + ": \"" + name + "\" names both a " + axes[i].second +
              " and a " + axes[j].second + "; one name must not label two axes");
        }
      }
    }
  }

  static ConnConfig build(const std::string& name,
                          const std::vector<std::pair<std::string, std::string>>& kvs,
                          const std::string& app_name,
                          const std::string& path) {
    ConnConfig cfg;
    cfg.name = name;
    std::string conninfo;
    bool has_app_name = false, has_kind = false;

    for (const auto& [key, val] : kvs) {
      // `kind` says what answers at the other end, and so which tools apply.
      // Consumed here: libpq has no such keyword and would reject the conninfo.
      if (key == "pooler") {
        if (!cfg.pooler.empty())
          throw std::runtime_error(path + ": [" + name + "] declares 'pooler' more than once");
        if (val.empty())
          throw std::runtime_error(path + ": [" + name + "] has an empty 'pooler'");
        cfg.pooler = val;
        continue;
      }
      if (key == "kind") {
        if (val != "postgres" && val != "pgbouncer")
          throw std::runtime_error(path + ": [" + name + "] kind = " + val +
                                   " is not known; use postgres (the default) or pgbouncer");
        // Two kinds would be decided by whichever line came last -- and the
        // kind decides which tools may reach the connection.
        if (has_kind)
          throw std::runtime_error(path + ": [" + name + "] declares 'kind' more than once");
        has_kind = true;
        cfg.kind = val;
        continue;
      }

      // GUCs in `options` are rejected by PgBouncer at startup
      // ("unsupported startup parameter in options: ..."), so a config that
      // relied on them would fail only at connect time, against the pooler
      // this server is built for. Reject it here with an explanation instead.
      if (key == "options")
        throw std::runtime_error(
          path + ": [" + name + "] sets 'options', which PgBouncer rejects as an "
          "unsupported startup parameter. pg-licht sets what it needs per "
          "transaction instead: the read-only guard always, and "
          "statement_timeout from the 'statement_timeout_ms' key in this "
          "section (default " + std::to_string(kDefaultStatementTimeoutMs) +
          "ms, 0 to disable)");

      // The statement ceiling. Consumed here rather than passed through:
      // statement_timeout is a GUC, so libpq would reject the conninfo, and it
      // is applied per transaction by Session instead.
      if (key == "statement_timeout_ms") {
        cfg.statement_timeout_ms = detail::statement_timeout_ms(
          val, path + ": [" + name + "] statement_timeout_ms");
        continue;
      }

      // Host capacity keys describe the machine, not the connection. They are
      // consumed here and never reach the conninfo -- libpq would reject the
      // whole string as an invalid option otherwise.
      if (key == "host_ram_mb") {
        cfg.capacity.ram_mb = detail::positive_int(val, path + ": [" + name + "] host_ram_mb");
        continue;
      }
      if (key == "host_reserved_mb") {
        cfg.capacity.reserved_mb =
          detail::positive_int(val, path + ": [" + name + "] host_reserved_mb");
        continue;
      }
      if (key == "host_vcpus") {
        cfg.capacity.vcpus = static_cast<int>(
          detail::positive_int(val, path + ": [" + name + "] host_vcpus"));
        continue;
      }
      if (key == "host_storage") { cfg.capacity.storage = val; continue; }
      if (key == "host_note")    { cfg.capacity.note = val;    continue; }

      // Topology keys describe where the connection sits, not how to reach it.
      // Like the capacity keys they must be consumed here: an unrecognised key
      // falls through into the conninfo below, and libpq rejects the whole
      // string with "invalid connection option" at connect time -- a failure
      // that surfaces on the first tool call rather than at startup.
      if (key == "instance" || key == "replication_group") {
        std::string& slot = (key == "instance") ? cfg.instance
                                                : cfg.replication_group;
        if (!slot.empty())
          throw std::runtime_error(path + ": [" + name + "] declares '" + key +
                                   "' more than once");
        if (val.empty())
          throw std::runtime_error(path + ": [" + name + "] has an empty '" +
                                   key + "'");
        slot = val;
        if (key == "instance") cfg.instance_source = "declared";
        continue;
      }
      if (key == "group") {
        for (const auto& g : detail::split_list(val, path + ": [" + name + "] group")) {
          if (std::find(cfg.groups.begin(), cfg.groups.end(), g) == cfg.groups.end())
            cfg.groups.push_back(g);
        }
        continue;
      }

      if (key == "service") cfg.service = val;
      else if (key == "host")   cfg.host   = val;
      else if (key == "port")   cfg.port   = val;
      else if (key == "dbname") cfg.dbname = val;
      else if (key == "user")   cfg.user   = val;
      else if (key == "application_name") has_app_name = true;

      if (!conninfo.empty()) conninfo += " ";
      conninfo += key + "=" + detail::quote_conninfo(val);
    }

    // A PgBouncer console is always the database named pgbouncer, so it is
    // supplied rather than required -- and a different dbname is refused, since
    // it would be a database reached through the pooler, not the pooler.
    // instance and replication_group describe PostgreSQL servers: on a pooler
    // they would put it into database sweeps it can never answer, so only
    // `group` is allowed, and "all my poolers" is a group sweep.
    // A route is looked up by the name the client asks the pooler for, so a
    // section declaring one must say that name itself; a service file's dbname
    // is deliberately never read.
    if (!cfg.pooler.empty() && cfg.dbname.empty() && !cfg.is_pooler())
      throw std::runtime_error(
        path + ": [" + name + "] declares pooler = " + cfg.pooler + " but no dbname; "
        "the route through a pooler is looked up by the database name, so set "
        "dbname in this section");
    if (cfg.is_pooler()) {
      if (!cfg.pooler.empty())
        throw std::runtime_error(
          path + ": [" + name + "] is kind = pgbouncer and declares pooler = " +
          cfg.pooler + "; 'pooler' belongs on a database section, naming the "
          "console that database is reached through");
      if (!cfg.instance.empty() || !cfg.replication_group.empty())
        throw std::runtime_error(
          path + ": [" + name + "] is kind = pgbouncer, and instance and "
          "replication_group describe PostgreSQL servers; label a pooler with "
          "'group' instead");
      if (!cfg.dbname.empty() && cfg.dbname != "pgbouncer")
        throw std::runtime_error(
          path + ": [" + name + "] is kind = pgbouncer but sets dbname = " +
          cfg.dbname + "; the console is always dbname pgbouncer -- a database "
          "reached through the pooler is an ordinary section without 'kind'");
      if (cfg.dbname.empty()) {
        cfg.dbname = "pgbouncer";
        if (!conninfo.empty()) conninfo += " ";
        conninfo += "dbname=pgbouncer";
      }
    }

    // Either a service (which supplies the rest from the service file) or at
    // least a dbname. Catching this here names the offending section, instead
    // of letting libpq fail later with "definition of service ... not found"
    // or a connect to an unintended default database.
    if (cfg.service.empty() && cfg.dbname.empty())
      throw std::runtime_error(
        path + ": [" + name + "] must set either 'service' or at least 'dbname'");

    if (!has_app_name) {
      if (!conninfo.empty()) conninfo += " ";
      conninfo += "application_name=" + detail::quote_conninfo(app_name);
    }

    if (cfg.capacity.configured()) cfg.capacity.source = "config file";

    cfg.conninfo = conninfo;
    return cfg;
  }
};


// Limits pg_licht applies to itself, from budgets.ini.
//
// Two budgets. What an EXPLAIN ANALYZE under caller-supplied planner settings
// may use, as shares of the host capacity declared for the connection (see
// analyze_budget in server.h) -- the defaults are the ratios 4.3.0 shipped
// with. And how large one answer may be before it is refused with a hint
// naming the arguments that narrow it (see payload_guard in server.h). The
// file exists so an operator can move either without a rebuild.
//
//   [analyze]
//   memory_percent   = 10   ; worst-case plan memory, % of host_ram_mb
//   vcpus_per_worker = 4    ; one parallel worker per this many host_vcpus
//
//   [payload]
//   max_kb = 0              ; largest answer returned whole; 0, the default, is off
//
// Strict, like the connections file: an unknown section or key, or a value out
// of range, fails at startup. A typo that silently kept the default would leave
// the operator believing a limit is in force that is not.
struct Budgets {
  int analyze_memory_percent = 10;
  int analyze_vcpus_per_worker = 4;
  // Off by default. The limit that matters is the client's, counted in
  // tokens, and how many bytes of these answers make a token has not been
  // measured against a real client -- so a byte default would be a guess,
  // and a guess set too low refuses answers a client would have taken. An
  // operator who knows their client's limit sets it.
  long long payload_max_kb = 0;
  // Functions by schema and name, for explainQuery's analyze. The gate that
  // refuses a volatile function reads what a function declares and not what
  // it does, and only the operator knows the functions of their own database:
  // one declared STABLE that ends sessions anyway is forbidden here, and one
  // that is volatile only because nobody labelled it is allowed here. By
  // name, every overload: the plan the gate reads does not print which
  // signature was meant.
  std::vector<std::pair<std::string, std::string>> analyze_forbidden;
  std::vector<std::pair<std::string, std::string>> analyze_allowed;
  std::string source = "built-in defaults";

  // "schema.name, schema.name" into pairs. The schema is required: a bare
  // name would forbid or allow whatever any schema calls by it. An empty
  // value is an empty list.
  static std::vector<std::pair<std::string, std::string>> function_list(
      const std::string& val, const std::string& where) {
    std::vector<std::pair<std::string, std::string>> out;
    if (val.empty()) return out;
    for (const std::string& item : detail::split_list(val, where)) {
      const auto dot = item.find('.');
      if (dot == std::string::npos || dot == 0 || dot + 1 == item.size() ||
          item.find('.', dot + 1) != std::string::npos ||
          item.find_first_of(" \t()\"") != std::string::npos)
        throw std::runtime_error(
          where + ": \"" + item + "\" is not schema.name; write the schema and the "
          "function's name as the catalog holds them, without quotes or parameters "
          "-- every function of that name is meant");
      out.emplace_back(item.substr(0, dot), item.substr(dot + 1));
    }
    return out;
  }

  // Which file to read, or "" for the built-in defaults. Pure, so the order is
  // testable without touching the environment:
  //   1. $PG_LICHT_BUDGETS, which must then exist
  //   2. budgets.ini beside the connections file in use
  //   3. ~/.config/pg_licht/budgets.ini (on Windows, %APPDATA%\pg_licht\)
  // 2 and 3 are honoured only when the file exists. `home` is what
  // kUserBaseEnv holds.
  static std::string resolve_path(const std::string& env_path,
                                  const std::string& config_path,
                                  const std::string& home) {
    auto exists = [](const std::string& p) {
      struct stat st {};
      return !p.empty() && ::stat(p.c_str(), &st) == 0;
    };
    if (!env_path.empty()) return env_path;
    if (!config_path.empty()) {
      // Windows takes either separator in a path, so a file is beside the
      // last of either.
#ifdef _WIN32
      const auto slash = config_path.find_last_of("/\\");
#else
      const auto slash = config_path.rfind('/');
#endif
      const std::string beside =
          (slash == std::string::npos ? std::string(".") : config_path.substr(0, slash)) +
          "/budgets.ini";
      if (exists(beside)) return beside;
    }
    if (!home.empty()) {
      const std::string def = default_file(home, "budgets.ini");
      if (exists(def)) return def;
    }
    return "";
  }

  static Budgets load(const std::string& path) {
    Budgets b;
    if (path.empty()) return b;

    struct stat st {};
    if (::stat(path.c_str(), &st) != 0)
      throw std::runtime_error("cannot read budgets file: " + path);
    // Holds no credentials, so it may be readable. It must not be WRITABLE by
    // anyone but its owner: these are limits, and a file another user can
    // edit is a limit another user can raise.
    // Not on Windows, for the reason given at the connections file's test in
    // ConnectionRegistry::from_ini.
#ifndef _WIN32
    if (st.st_mode & 0022)
      throw std::runtime_error(
        "budgets file " + path + " is group/world writable, so another user "
        "could raise its limits. Run: chmod go-w " + path);
#endif

    std::ifstream in(path);
    if (!in) throw std::runtime_error("cannot open budgets file: " + path);
    return parse(in, path, b);
  }

  // The parser itself, from any stream; `path` only labels the messages. See
  // ConnectionRegistry::from_ini_text for why it is split from the file.
  static Budgets parse_text(const std::string& text, const std::string& label) {
    std::istringstream in(text);
    return parse(in, label, Budgets{});
  }

  static Budgets parse(std::istream& in, const std::string& path, Budgets b) {
    std::string line, section;
    size_t lineno = 0;
    while (std::getline(in, line)) {
      lineno++;
      const std::string where = path + ":" + std::to_string(lineno);
      // Comments may follow a value, as in the example above.
      const auto semi = line.find_first_of(";#");
      std::string t = detail::trim(semi == std::string::npos ? line : line.substr(0, semi));
      if (t.empty()) continue;
      if (t[0] == '[') {
        const auto close = t.find(']');
        if (close == std::string::npos)
          throw std::runtime_error(where + ": unterminated section header");
        section = detail::trim(t.substr(1, close - 1));
        if (section != "analyze" && section != "payload")
          throw std::runtime_error(where + ": unknown section [" + section +
                                   "]; budgets.ini has [analyze] and [payload]");
        continue;
      }
      const auto eq = t.find('=');
      if (eq == std::string::npos)
        throw std::runtime_error(where + ": expected key = value");
      if (section.empty())
        throw std::runtime_error(where + ": key outside a section; put it under "
                                 "[analyze] or [payload]");
      const std::string key = detail::trim(t.substr(0, eq));
      const std::string val = detail::trim(t.substr(eq + 1));
      if (section == "payload") {
        if (key != "max_kb")
          throw std::runtime_error(where + ": unknown key \"" + key + "\" in [payload]; "
                                   "expected max_kb");
        // 0 is meaningful here -- it turns the guard off -- so it is accepted
        // before positive_int, which refuses it.
        const long long v = val == "0" ? 0 : detail::positive_int(val, where + " max_kb");
        if (v > 1048576)
          throw std::runtime_error(where + " max_kb: " + val + " is out of range; "
                                   "0 (off) to 1048576");
        b.payload_max_kb = v;
        continue;
      }
      if (key == "memory_percent") {
        const long long v = detail::positive_int(val, where + " memory_percent");
        if (v > 100)
          throw std::runtime_error(where + " memory_percent: " + val +
                                   " is more than the whole of host_ram_mb; 1 to 100");
        b.analyze_memory_percent = static_cast<int>(v);
      } else if (key == "vcpus_per_worker") {
        const long long v = detail::positive_int(val, where + " vcpus_per_worker");
        if (v > 1024)
          throw std::runtime_error(where + " vcpus_per_worker: " + val + " is out of range; 1 to 1024");
        b.analyze_vcpus_per_worker = static_cast<int>(v);
      } else if (key == "forbidden_functions") {
        b.analyze_forbidden = function_list(val, where + " forbidden_functions");
      } else if (key == "allowed_functions") {
        b.analyze_allowed = function_list(val, where + " allowed_functions");
      } else {
        throw std::runtime_error(where + ": unknown key \"" + key + "\" in [analyze]; "
                                 "expected memory_percent, vcpus_per_worker, "
                                 "forbidden_functions or allowed_functions");
      }
    }
    b.source = path;
    return b;
  }
};

}  // namespace pglicht
