# Installing pg-licht

Pre-built packages and binaries for every supported platform. To compile from source
instead, see [BUILD.md](BUILD.md).

Every channel below installs the manual page, except the Windows archive, so once installed:

```bash
man pg_licht_mcp
```

is the reference for configuration, connection strings, all 76 operations, and MCP client
setup.

## Homebrew (macOS and Linux)

```bash
brew tap sqlambda/pg-licht
brew install pg-licht
```

## Pre-built packages and binaries

Download the latest release for your platform from the
[releases page](https://github.com/sqlambda/pg_licht/releases):

| Platform | File | Format |
|----------|------|--------|
| Debian 13 (Trixie) x86_64 | `pg_licht_mcp-linux-x86_64-debian13.deb` | `.deb` |
| Debian 13 (Trixie) arm64 | `pg_licht_mcp-linux-arm64-debian13.deb` | `.deb` |
| Rocky Linux 9 x86_64 | `pg_licht_mcp-linux-x86_64-rocky9.rpm` | `.rpm` |
| Rocky Linux 9 arm64 | `pg_licht_mcp-linux-arm64-rocky9.rpm` | `.rpm` |
| Linux x86_64 (generic) | `pg_licht_mcp-linux-x86_64.tar.gz` | tarball |
| Linux arm64 (generic) | `pg_licht_mcp-linux-arm64.tar.gz` | tarball |
| macOS Apple Silicon | `pg_licht_mcp-macos-arm64.tar.gz` | tarball |
| Windows x86_64 | `pg_licht_mcp-windows-x86_64.zip` | zip |

### Debian / Ubuntu / other apt-based distros (`.deb`)

```bash
sudo apt install ./pg_licht_mcp-linux-x86_64-debian13.deb
```

Use `apt install ./file.deb` rather than `dpkg -i` so apt resolves the dependencies
automatically. They are derived from the binary at build time: `libpq5` 10 or later and the
C and C++ runtimes. Debian's own `libpq5` satisfies them, so the PostgreSQL project's apt
repository is not needed for this package. Installs `/usr/bin/pg_licht_mcp`, already on
`PATH`.

### Rocky Linux / RHEL / Fedora / other dnf-based distros (`.rpm`)

The package depends on `libpq5` from the PostgreSQL project's own repository (PGDG), not on
the distribution's `libpq`. Enable that repository first, then install:

```bash
sudo dnf install -y https://download.postgresql.org/pub/repos/yum/reporpms/EL-9-$(uname -m)/pgdg-redhat-repo-latest.noarch.rpm
sudo dnf install ./pg_licht_mcp-linux-x86_64-rocky9.rpm
```

`dnf install ./file.rpm` then resolves `libpq5` from PGDG's `pgdg-common` repository, while
`rpm -i` will not resolve it at all. Without the repository, dnf stops with
`nothing provides libpq5`. The repository command above is for EL 9; Fedora has its own
PGDG repository package on the same site. If the distribution's `libpq` is already
installed, `libpq5` replaces it: it provides the same library and satisfies the packages
that depended on it. Installs `/usr/bin/pg_licht_mcp`.

### Generic tarball (any glibc-based Linux, or macOS)

The archive holds a standard prefix tree — `bin/pg_licht_mcp` and
`share/man/man1/pg_licht_mcp.1` — so it can be unpacked directly onto a prefix.

System-wide, into `/usr/local`:

```bash
sudo tar -xzf pg_licht_mcp-linux-x86_64.tar.gz -C /usr/local
```

`/usr/local/bin` is on `PATH` and `/usr/local/share/man` is on the default `MANPATH`, so
both the binary and `man pg_licht_mcp` work immediately.

For a single user, into `~/.local`:

```bash
mkdir -p ~/.local
tar -xzf pg_licht_mcp-linux-x86_64.tar.gz -C ~/.local
```

Add `~/.local/bin` to your `PATH` if it is not already there. Most distributions add
`~/.local/share/man` to the man search path automatically; if `man pg_licht_mcp` does not
find it, export `MANPATH="$HOME/.local/share/man:$MANPATH"`.

### Windows (`.zip`)

The archive holds `pg_licht_mcp.exe`, the licence, a `README.txt` and, under `licenses`,
the notices of the libraries linked into the program. The program needs
nothing beside it: no PostgreSQL installation, no runtime, no other library. Unpack it
wherever you keep programs and give your MCP client the full path:

```powershell
Expand-Archive pg_licht_mcp-windows-x86_64.zip -DestinationPath "$env:LOCALAPPDATA\pg_licht"
& "$env:LOCALAPPDATA\pg_licht\pg_licht_mcp.exe" --version
```

It is not signed, so Windows may ask before running a file it has not seen; the checksum
and the attestation under [Verify the installation](#verify-the-installation) are how to
know it is the one built here.

Four things differ from the other platforms:

- The default files are `%APPDATA%\pg_licht\connections.ini` and
  `%APPDATA%\pg_licht\budgets.ini`, beside the `%APPDATA%\postgresql\` where libpq keeps
  `pgpass.conf`.
- The permissions of those files are not tested, as libpq does not test its password file
  on Windows. Keep them in `%APPDATA%`, which the other users of the machine cannot read;
  its administrators can. It is the roaming part of your profile, so where a domain keeps
  roaming profiles the files are copied to its profile server with the rest.
- The path is read in the system's ANSI code page. A profile directory whose name has a
  character outside it is not found: keep the files in a directory the code page can
  spell and name it with `--config` or `PG_LICHT_CONFIG`.
- There is no `SIGHUP`. A changed file is read at the next request.

The archive carries no manual page; the same manual is
[online](https://sqlambda.github.io/pg_licht/).

## FreeBSD (build from source)

There is no FreeBSD package yet. It builds and passes the full test suite on FreeBSD
14.5 and 15.1, with the base system's clang and packaged dependencies:

As root (a stock FreeBSD has neither `sudo` nor `git`, so install them here if you want
them):

```sh
pkg install git cmake pkgconf nlohmann-json postgresql-libpqxx
```

`postgresql-libpqxx` pulls in `postgresql18-client`, which provides libpq. Then, as any
user:

```sh
git clone https://github.com/sqlambda/pg_licht && cd pg_licht/cpp
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DPGLICHT_WERROR=OFF
cmake --build build --target pg_licht_mcp
```

`-DPGLICHT_WERROR=OFF` because a git checkout treats warnings as errors by default -- the
project's own policy, enforced in CI -- and a newer compiler than CI's can add a warning
that is not yours to fix. A source tarball defaults to off.

Then, as root again, `cmake --install build --prefix /usr/local`.

`/usr/local/bin/pg_licht_mcp` and `man pg_licht_mcp` then work as on Linux. To run the
test suite as well, add `googletest bash postgresql18-server postgresql18-contrib
pgbouncer`, drop `-DBUILD_TESTING=OFF`, and run
`PG_BINDIR=/usr/local/bin bash test/run-pooled-tests.sh`. A few tests need a second
loopback address, which FreeBSD does not route by default: as root,
`ifconfig lo0 alias 127.0.0.2/32`. Without it those tests skip, and their message says
so; on Linux, where the address always exists, the rig fails instead.

## Verify the installation

```bash
command -v pg_licht_mcp     # where it landed
pg_licht_mcp --help         # usage and connection resolution order
man pg_licht_mcp            # the full manual
```

A file downloaded from the releases page can be checked against its build provenance,
from 4.6.0 on: a signed statement that it was built by this repository's release workflow
from the tagged commit. It needs the GitHub CLI:

```bash
gh attestation verify pg_licht_mcp-linux-x86_64-debian13.deb --repo sqlambda/pg_licht
```

Or, without it, against the `SHA256SUMS` file published beside the assets:

```bash
sha256sum -c --ignore-missing SHA256SUMS      # macOS: shasum -a 256 -c --ignore-missing SHA256SUMS
```

Then point it at a database:

```bash
DATABASE_URL="postgresql://user:pass@host/dbname" pg_licht_mcp
```

It speaks JSON-RPC 2.0 on stdin/stdout and is normally launched by an MCP client rather
than run by hand — see the EXAMPLES section of `man pg_licht_mcp` for Claude Code, Claude
Desktop, and Grok Build setup.

## Uninstall

```bash
brew uninstall pg-licht                 # Homebrew
sudo apt remove pg-licht                # deb
sudo dnf remove pg-licht                # rpm
```

For a tarball install, remove the two files it added:

```bash
sudo rm /usr/local/bin/pg_licht_mcp /usr/local/share/man/man1/pg_licht_mcp.1
```
