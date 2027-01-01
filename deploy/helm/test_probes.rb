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
  startup = pod.fetch("containers").fetch(0).fetch("command")
  raise "reader check must fail closed" unless startup[0..1] == ["/bin/sh", "-ec"]
  raise "reader check before server startup" unless startup.last.lines.map(&:strip).last(2) == [
    "/usr/local/bin/nodus-check-reader /usr/local/bin/nodus_server", "exec /usr/local/bin/nodus_server"
  ]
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

options = "replicaCount=3,cluster.tls.enabled=true,cluster.tls.existingSecret=peers,existingSecret=admin,networkPolicy.enabled=true"
rendered, result = Open3.capture2(*helm, "template", "test", "deploy/helm/nodusdb", "--set", options)
abort "peer TLS rendering failed" unless result.success?
objects = YAML.load_stream(rendered).compact.to_h { |r| [r.fetch("kind"), r] }
raise "unexpected credentials" if objects.key?("Secret")
pod = objects.fetch("StatefulSet").dig("spec", "template", "spec")
server = pod.fetch("containers").first
raise "admin credentials" unless server["env"].map { |e| e.dig("valueFrom", "secretKeyRef", "name") }.compact == %w[admin admin]
raise "peer identity" unless pod["volumes"].any? { |v| v.dig("secret", "secretName") == "peers" }
raise "advertisement" unless server["command"].last.include?('test-nodusdb:8090')
raise "seed address" unless server["command"].last.include?('test-nodusdb-0.test-nodusdb:8088')
raise "peer config" unless objects.fetch("ConfigMap").dig("data", "nodus.toml").include?("[cluster.tls]")
raise "policy" unless objects.fetch("NetworkPolicy").dig("spec", "ingress", 0, "ports").map { |p| p["port"] } == %w[http raft]
raise "pod defaults" unless pod.dig("securityContext", "seccompProfile", "type") == "RuntimeDefault" && pod["terminationGracePeriodSeconds"] == 60
raise "resources" unless server.dig("resources", "requests", "memory")
["cluster.tls.enabled=true", "#{options},cluster.tls.port=8088", "#{options},config.adminPassword=ambiguous"].each do |bad|
  _, _, status = Open3.capture3(*helm, "template", "test", "deploy/helm/nodusdb", "--set", bad)
  raise "accepted invalid chart input" if status.success?
end
puts "Validated peer mTLS, existing admin Secret, pod defaults and ingress policy"
