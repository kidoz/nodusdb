# Run from the repository root with either "ruby deploy/helm/test_probes.rb"
# or a Helm command prefix (e.g. docker run ... alpine/helm).
require "open3"
require "yaml"

helm = ARGV.empty? ? ["helm"] : ARGV
["http", "https", "mtls"].each do |mode|
  values = ["serviceMonitor.enabled=true"]
  values << "tls.enabled=true" unless mode == "http"
  if mode == "mtls"
    values.concat(["tls.requireClientAuth=true", "tls.clientCa=test-ca", "tls.probeClientSecret=probe",
                   "serviceMonitor.tlsConfig.cert.secret.name=scrape", "serviceMonitor.tlsConfig.cert.secret.key=tls.crt",
                   "serviceMonitor.tlsConfig.keySecret.name=scrape", "serviceMonitor.tlsConfig.keySecret.key=tls.key"])
  end
  rendered, result = Open3.capture2(*helm, "template", "test", "deploy/helm/nodusdb", "--set", values.join(","))
  abort "Helm rendering failed for #{mode}" unless result.success?
  resources = YAML.load_stream(rendered).compact
  pod = resources.find { |r| r["kind"] == "StatefulSet" }.fetch("spec").fetch("template").fetch("spec")
  endpoints = resources.find { |r| r["kind"] == "ServiceMonitor" }.fetch("spec").fetch("endpoints")
  scrape = endpoints.fetch(0)
  scheme = mode == "http" ? "http" : "https"
  raise "metrics scheme for #{mode}" unless scrape.fetch("scheme") == scheme
  raise "metrics path" unless scrape.fetch("path") == "/metrics"
  if mode != "http"
    raise "server name" unless scrape.fetch("tlsConfig").fetch("serverName") == "test-nodusdb.default.svc"
  end
  if mode == "mtls"
    raise "scrape identity" unless scrape["tlsConfig"].dig("cert", "secret", "name") == "scrape" && scrape["tlsConfig"].dig("keySecret", "name") == "scrape"
    raise "probe identity" unless pod["volumes"].any? { |v| v.dig("secret", "secretName") == "probe" }
  end
  { "livenessProbe" => "/healthz", "readinessProbe" => "/readyz" }.each do |kind, path|
    probe = pod.fetch("containers").fetch(0).fetch(kind)
    if mode == "mtls"
      cmd = probe.fetch("exec").fetch("command")
      raise kind unless cmd.first == "curl" && cmd.last == "https://test-nodusdb.default.svc:8088#{path}"
      { "--cacert" => "ca.crt", "--cert" => "tls.crt", "--key" => "tls.key" }.each do |flag, file|
        raise "probe #{flag}" unless cmd.fetch(cmd.index(flag) + 1) == "/etc/nodus/probe/#{file}"
      end
    else
      raise kind unless probe["httpGet"] == { "scheme" => scheme.upcase, "path" => path, "port" => "http" }
    end
  end
end
puts "Validated HTTP, HTTPS and mTLS probe and scrape configuration"
