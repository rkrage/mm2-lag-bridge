# frozen_string_literal: true

require "tempfile"

RSpec.describe Mm2LagBridge::Config do
  let(:settings) do
    {
      "connect" => {
        "offsets_topic" => "mm2-offsets.source.internal",
        "configs_topic" => "mm2-configs.source.internal",
        "kafka" => { "bootstrap.servers" => "target:9092" },
      },
      "connectors" => [
        { "name" => "MirrorSourceConnector", "group" => "mm2-source-to-target",
          "source" => { "bootstrap.servers" => "source:9092", "security.protocol" => "SASL_SSL" } },
      ],
    }
  end

  it "reads the Connect topics, their cluster, and each connector" do
    config = described_class.new(settings)

    expect(config.offsets_topic).to eq("mm2-offsets.source.internal")
    expect(config.configs_topic).to eq("mm2-configs.source.internal")
    expect(config.connect_kafka).to eq("bootstrap.servers" => "target:9092")
    expect(config.connectors.map(&:to_h)).to eq([
      { name: "MirrorSourceConnector", group: "mm2-source-to-target",
        source_kafka: { "bootstrap.servers" => "source:9092", "security.protocol" => "SASL_SSL" } },
    ])
    expect(config.interval_seconds).to eq(10)
  end

  it "accepts a custom interval" do
    expect(described_class.new(settings.merge("interval_seconds" => 2.5)).interval_seconds).to eq(2.5)
  end

  it "loads YAML rendered with ERB" do
    file = Tempfile.new(["config", ".yml"])
    file.write(<<~YAML)
      connect:
        offsets_topic: offsets
        configs_topic: configs
        kafka:
          bootstrap.servers: target:9092
      connectors:
        - name: mm2
          group: mm2-group
          source:
            bootstrap.servers: source:9092
            sasl.password: <%= "from-env" %>
    YAML
    file.close

    expect(described_class.load(file.path).connectors.first.source_kafka["sasl.password"]).to eq("from-env")
  ensure
    file&.unlink
  end

  {
    "a missing offsets topic" => ->(s) { s["connect"].delete("offsets_topic") },
    "a missing configs topic" => ->(s) { s["connect"].delete("configs_topic") },
    "connect without bootstrap.servers" => ->(s) { s["connect"]["kafka"] = {} },
    "no connectors" => ->(s) { s["connectors"] = [] },
    "a connector without a group" => ->(s) { s["connectors"][0].delete("group") },
    "a connector without a source cluster" => ->(s) { s["connectors"][0].delete("source") },
    "two connectors sharing a group" => ->(s) { s["connectors"] << s["connectors"][0].merge("name" => "other") },
    "a non-positive interval" => ->(s) { s["interval_seconds"] = 0 },
  }.each do |description, change|
    it "rejects #{description}" do
      broken = Marshal.load(Marshal.dump(settings)).tap(&change)

      expect { described_class.new(broken) }.to raise_error(Mm2LagBridge::Config::Error)
    end
  end
end
