class Dbvr < Formula
  desc "Command-line interface for working with databases (DBeaver CLI CE)"
  homepage "https://github.com/12Juice/homebrew-dbvr"
  url "https://github.com/12Juice/homebrew-dbvr/releases/download/v26.3.2/dbvr-26.3.2-macos-aarch64.tar.gz"
  version "26.3.2"
  sha256 "56738d1a93ba638e8cd12fab43e19cb2db75cbbd9177d963160fb08a5e5a7a1d"
  license "Apache-2.0"

  depends_on :macos

  def install
    # Homebrew descends into the single top-level directory (dbvr.app)
    # of the tarball, so the working directory is the app bundle root.
    (prefix/"dbvr.app").install "Contents"

    # The Maven-built bundle ships the native launcher as Contents/MacOS/dbvr.
    # The official dmg wraps it in a shell script (Contents/MacOS/dbvr) that
    # invokes the native launcher as dbvr-launcher with -launcher, plus an
    # Eclipse/dbvr-launcher.ini symlink. Without this wrapper, calling the
    # native launcher directly can abort inside NSApplication (reuseWorkbench).
    macos = prefix/"dbvr.app/Contents/MacOS"
    eclipse = prefix/"dbvr.app/Contents/Eclipse"
    mv macos/"dbvr", macos/"dbvr-launcher"
    (macos/"dbvr").write <<~SH
      #!/bin/sh

      set -e

      cd -P .
      export DBVR_LAUNCH_CWD="$PWD"

      launcher=$0
      case "$launcher" in
          /*) ;;
          *) launcher="$PWD/$launcher" ;;
      esac

      while [ -L "$launcher" ]; do
          target=$(/usr/bin/readlink "$launcher")
          case "$target" in
              /*) launcher=$target ;;
              *) launcher="${launcher%/*}/$target" ;;
          esac
      done

      launcher_dir=$(cd -P "${launcher%/*}" && pwd -P)
      exec "$launcher_dir/dbvr-launcher" -launcher "$launcher_dir/dbvr" "$@"
    SH
    chmod 0755, macos/"dbvr"
    ln_sf "dbvr.ini", eclipse/"dbvr-launcher.ini"

    # dbvr is a CLI tool, but Eclipse's launcher registers a GUI app with
    # NSApplication. LSUIElement keeps it out of the Dock (no bouncing icon
    # on every invocation).
    system "/usr/libexec/PlistBuddy",
           "-c", "Add :LSUIElement bool true",
           prefix/"dbvr.app/Contents/Info.plist"

    (bin/"dbvr").write <<~SH
      #!/bin/sh
      exec "#{prefix}/dbvr.app/Contents/MacOS/dbvr" "$@"
    SH
    chmod 0755, bin/"dbvr"
  end

  test do
    # Do not launch dbvr here: brew test runs inside Homebrew's sandbox,
    # where Eclipse's NSApplication registration aborts with SIGABRT and
    # pops a crash dialog. Verify the installed layout and wrapper instead.
    assert_path_exists prefix/"dbvr.app/Contents/MacOS/dbvr-launcher"
    assert_path_exists prefix/"dbvr.app/Contents/MacOS/dbvr"
    assert_path_exists prefix/"dbvr.app/Contents/Eclipse/dbvr-launcher.ini"
    assert_match "exec \"#{prefix}/dbvr.app/Contents/MacOS/dbvr\"", (bin/"dbvr").read
    assert_match "dbvr-launcher", (prefix/"dbvr.app/Contents/MacOS/dbvr").read
    assert_match "LSUIElement", (prefix/"dbvr.app/Contents/Info.plist").read
  end
end
