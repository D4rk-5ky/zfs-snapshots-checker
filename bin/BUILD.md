# Linux executable build

Application: **ZFS Snapshots Checker 2.4.4**  
Built: **2026-12-03**  
Base Next commit: `e5f6ddf126127292944af82e9ce368a74b842174` plus the 2.4.4 changes in this commit.  
Source file SHA-256: `eb8cf577d900d51c7a5e9fd62062f3681b36b58f1c2f568453de4a08c9bb4ad6`

## Platform and requirements

- Linux x86-64, Ubuntu 26.04, glibc 2.43.
- Build interpreter: CPython 3.14.4.
- PyInstaller 6.22.3; other exact build tools are pinned in `dependencies.txt`.
- One-file console executable built with `--clean --onefile --noupx` using the command in the root README.
- Binary size: 9343096 bytes.
- Binary SHA-256: `5a5cad1d160d66d76fabfcc3f3ab34d599938dad2735a0e0d9b369a2d854508c` (also recorded in `SHA256SUMS`).

Python is bundled; users still need their host ZFS command, Sanoid configuration, and private dataset list. This binary was validated on the listed environment only. Rebuild on the oldest Linux/glibc and architecture you intend to support. No Windows, macOS, ARM, or older-glibc compatibility claim is made. The binary extracts libraries to a temporary directory at startup; that filesystem must permit executable mappings.

## Verification

- All pinned Python build dependencies passed `pip check`.
- Source and frozen executable both report 2.4.4 and display CLI help.
- Frozen `--version` also passed with an empty executable search path, without an external Python command.
- Source and frozen executable passed a temporary mocked-ZFS integration fixture covering JSON, ignore filtering, exact/recursive dataset allow-lists, invalid options and missing inputs, non-Sanoid default script generation, explicit mode override, and preflight held/missing/unverifiable snapshots.
- Only mocked `zfs list` and `zfs holds` were invoked. No real storage was accessed; generated scripts were never executed. Live ZFS integration is not tested here.
- 319 binary/archive components were checked for known personal strings and personal home/build paths; no matches were found. This targeted scan is not a guarantee against arbitrary hidden data. Dataset inventories, generated cleanup scripts, and Git metadata are not bundled.
- `build/`, `dist/`, generated spec files, the venv, and caches are excluded from the commit. Only the finished binary, checksum, and this build record are published under `bin/`.

See the root README for the venv setup and exact build commands. This build commit does not rewrite the pre-existing repository history or resolve historical audit findings.
