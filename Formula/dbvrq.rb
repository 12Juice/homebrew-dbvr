class Dbvrq < Formula
  desc "Persistent local JDBC daemon and query client for dbvr"
  homepage "https://github.com/12Juice/homebrew-dbvr"
  url "https://github.com/12Juice/homebrew-dbvr.git",
      using:   :git,
      branch:  "main"
  version "0.1.0"
  license "MIT"
  head "https://github.com/12Juice/homebrew-dbvr.git", branch: "main"

  depends_on "openjdk"
  depends_on "python@3.13"

  resource "mysql-connector-j" do
    url "https://repo.maven.apache.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar"
    sha256 "e2a3b2fc726a1ac64e998585db86b30fa8bf3f706195b78bb77c5f99bf877bd9"
  end

  resource "dmjdbc" do
    url "https://repo.maven.apache.org/maven2/com/dameng/DmJdbcDriver18/8.1.3.62/DmJdbcDriver18-8.1.3.62.jar"
    sha256 "327bade775f4f15b97618bc9736a4625def52701cf53f5ef5ad72580797e6e45"
  end

  def install
    libexec.install "src/DbvrDaemon.java"
    libexec.install "bin/dbvrq"
    libexec.install "share/connections.example.json"

    (libexec/"drivers").mkpath
    resource("mysql-connector-j").stage do
      (libexec/"drivers").install "mysql-connector-j-8.0.33.jar"
    end
    resource("dmjdbc").stage do
      (libexec/"drivers").install "DmJdbcDriver18-8.1.3.62.jar"
    end

    (libexec/"classes").mkpath
    system formula_opt_bin("openjdk")/"javac",
           "-d", libexec/"classes",
           libexec/"DbvrDaemon.java"

    (bin/"dbvr-daemon").write <<~SH
      #!/bin/sh
      exec "#{formula_opt_bin("openjdk")}/java" -Xmx512m \
        -cp "#{libexec}/classes:#{libexec}/drivers/*" \
        DbvrDaemon "${DBVR_DAEMON_CONFIG:-$HOME/.config/dbvr-daemon/connections.json}"
    SH
    chmod 0755, bin/"dbvr-daemon"

    (bin/"dbvrq").write <<~SH
      #!/bin/sh
      exec "#{formula_opt_bin("python@3.13")}/python3.13" "#{libexec}/dbvrq" "$@"
    SH
    chmod 0755, bin/"dbvrq"

    (share/"dbvrq").install "share/connections.example.json"
  end

  def caveats
    <<~EOS
      Create the connections file before starting the service:
        mkdir -p ~/.config/dbvr-daemon
        cp #{opt_share}/dbvrq/connections.example.json ~/.config/dbvr-daemon/connections.json
        chmod 600 ~/.config/dbvr-daemon/connections.json

      Then edit the file with your database credentials and run:
        brew services start dbvrq
    EOS
  end

  service do
    run [opt_bin/"dbvr-daemon"]
    keep_alive true
    log_path var/"log/dbvr-daemon.log"
    error_log_path var/"log/dbvr-daemon.log"
  end

  test do
    system bin/"dbvrq", "--help"
  end
end
