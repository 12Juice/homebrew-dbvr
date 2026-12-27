class Dbvr < Formula
  desc "Command-line interface for working with databases (DBeaver CLI CE)"
  homepage "https://github.com/12Juice/homebrew-dbvr"
  url "https://github.com/12Juice/homebrew-dbvr/releases/download/v26.3.2/dbvr-26.3.2-macos-aarch64.tar.gz"
  version "26.3.2"
  sha256 "7f407990d7c6ca33f02f706febabca3f1a2075f73e2d7f69e7dff7542af645fb"
  license "Apache-2.0"

  depends_on :macos

  def install
    # Homebrew descends into the single top-level directory (dbvr.app)
    # of the tarball, so the working directory is the app bundle root.
    (prefix/"dbvr.app").install "Contents"
    (bin/"dbvr").write <<~SH
      #!/bin/sh
      exec "#{opt_prefix}/dbvr.app/Contents/MacOS/dbvr" "$@"
    SH
    chmod 0755, bin/"dbvr"
  end

  test do
    assert_match "dbvr 26.3.2", shell_output("#{bin}/dbvr --version")
  end
end
