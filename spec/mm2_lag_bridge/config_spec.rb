# frozen_string_literal: true

require "tempfile"

RSpec.describe MM2LagBridge::Config do
  let(:settings) do
    {
      "clusters" => {
        "source" => { "bootstrap.servers" => "source:9092", "security.protocol" => "SASL_SSL" },
        "target" => { "bootstrap.servers" => "target:9092" },
      },
      "consumer_groups" => [
        {
          "name" => "mm2-source-to-target",
          "cluster" => "source",
          "kafka_connect" => {
            "cluster" => "target",
            "connector_name" => "MirrorSourceConnector",
            "offsets_topic" => "mm2-offsets.source.internal",
            "configs_topic" => "mm2-configs.source.internal",
          },
        },
      ],
    }
  end

  def group(settings) = settings["consumer_groups"][0]
  def connect(settings) = group(settings)["kafka_connect"]

  it "reads the clusters and each consumer group" do
    config = described_class.new(settings)

    expect(config.clusters["target"]).to eq("bootstrap.servers" => "target:9092")
    expect(config.consumer_groups.map(&:to_h)).to eq([
      { name: "mm2-source-to-target", cluster: "source", connect_cluster: "target",
        connector_name: "MirrorSourceConnector", offsets_topic: "mm2-offsets.source.internal",
        configs_topic: "mm2-configs.source.internal" },
    ])
    expect(config.interval_seconds).to eq(10)
  end

  it "accepts a custom interval" do
    expect(described_class.new(settings.merge("interval_seconds" => 2.5)).interval_seconds).to eq(2.5)
  end

  it "doesn't halt on errors unless asked to" do
    expect(described_class.new(settings).halt_on_error).to be(false)
    expect(described_class.new(settings.merge("halt_on_error" => true)).halt_on_error).to be(true)
  end

  it "makes the configs topic optional" do
    connect(settings).delete("configs_topic")

    expect(described_class.new(settings).consumer_groups.first.configs_topic).to be_nil
  end

  it "allows groups with the same name on different clusters" do
    settings["consumer_groups"] << group(settings).merge("cluster" => "target")

    expect(described_class.new(settings).consumer_groups.map(&:cluster)).to eq(%w[source target])
  end

  it "loads YAML rendered with ERB" do
    file = Tempfile.new(["config", ".yml"])
    file.write(<<~YAML)
      clusters:
        source:
          bootstrap.servers: source:9092
          sasl.password: <%= "from-env" %>
        target:
          bootstrap.servers: target:9092
      consumer_groups:
        - name: mm2-group
          cluster: source
          kafka_connect:
            cluster: target
            connector_name: mm2
            offsets_topic: offsets
    YAML
    file.close

    expect(described_class.load(file.path).clusters["source"]["sasl.password"]).to eq("from-env")
  ensure
    file&.unlink
  end

  {
    "no clusters" => ->(s) { s.delete("clusters") },
    "a cluster without bootstrap.servers" => ->(s) { s["clusters"]["target"] = {} },
    "no consumer groups" => ->(s) { s["consumer_groups"] = [] },
    "a group without a name" => ->(s) { group(s).delete("name") },
    "a group without a cluster" => ->(s) { group(s).delete("cluster") },
    "a group with an unknown cluster" => ->(s) { group(s)["cluster"] = "elsewhere" },
    "a group without kafka_connect" => ->(s) { group(s).delete("kafka_connect") },
    "a Connect cluster that's unknown" => ->(s) { connect(s)["cluster"] = "elsewhere" },
    "a missing connector name" => ->(s) { connect(s).delete("connector_name") },
    "a missing offsets topic" => ->(s) { connect(s).delete("offsets_topic") },
    "an empty configs topic" => ->(s) { connect(s)["configs_topic"] = "" },
    "the same group on the same cluster twice" => ->(s) { s["consumer_groups"] << group(s) },
    "a non-positive interval" => ->(s) { s["interval_seconds"] = 0 },
    "a halt_on_error that isn't true or false" => ->(s) { s["halt_on_error"] = "yes" },
  }.each do |description, change|
    it "rejects #{description}" do
      broken = Marshal.load(Marshal.dump(settings)).tap { |s| instance_exec(s, &change) }

      expect { described_class.new(broken) }.to raise_error(MM2LagBridge::Config::Error)
    end
  end
end
