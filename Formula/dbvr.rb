class Dbvr < Formula
  desc "Command-line interface for working with databases (DBeaver CLI CE)"
  homepage "https://github.com/12Juice/homebrew-dbvr"
  url "https://github.com/12Juice/homebrew-dbvr/releases/download/v26.3.2.dbvr1/dbvr-26.3.2.dbvr1-macos-aarch64.tar.gz"
  version "26.3.2.dbvr1"
  sha256 "0f313dfa343ab0a0234ce7d2062bbb1a1873d461e46d73f03b7484274b58a921"
  license "Apache-2.0"

  depends_on :macos

  def install
    # Homebrew descends into the single top-level directory (dbvr.app)
    # of the tarball, so the working directory is the app bundle root.
    (prefix/"dbvr.app").install "Contents"

    # The tarball ships the Go thin client as Contents/MacOS/dbvr and the
    # Eclipse native launcher as Contents/MacOS/dbvr-launcher. The symlink
    # lets the Eclipse launcher find dbvr.ini under its installed name.
    macos = prefix/"dbvr.app/Contents/MacOS"
    eclipse = prefix/"dbvr.app/Contents/Eclipse"
    chmod 0755, macos/"dbvr"
    chmod 0755, macos/"dbvr-launcher"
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
    assert_predicate prefix/"dbvr.app/Contents/MacOS/dbvr", :executable?
    assert_predicate prefix/"dbvr.app/Contents/MacOS/dbvr-launcher", :executable?
    assert_equal "\xCF\xFA\xED\xFE".b, (prefix/"dbvr.app/Contents/MacOS/dbvr").binread(4)
    assert_equal "\xCF\xFA\xED\xFE".b, (prefix/"dbvr.app/Contents/MacOS/dbvr-launcher").binread(4)
    assert_match "exec \"#{prefix}/dbvr.app/Contents/MacOS/dbvr\"", (bin/"dbvr").read
    assert_match "LSUIElement", (prefix/"dbvr.app/Contents/Info.plist").read
  end
end
