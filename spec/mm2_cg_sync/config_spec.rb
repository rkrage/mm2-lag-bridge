# frozen_string_literal: true

require "tempfile"

RSpec.describe Mm2CgSync::Config do
  let(:settings) do
    {
      "offsets" => { "topic" => "mm2-offsets.source.internal", "kafka" => { "bootstrap.servers" => "target:9092" } },
      "connectors" => [
        { "name" => "MirrorSourceConnector", "group" => "mm2-source-to-target",
          "source" => { "bootstrap.servers" => "source:9092", "security.protocol" => "SASL_SSL" } },
      ],
    }
  end

  it "reads the offsets topic, its cluster, and each connector" do
    config = described_class.new(settings)

    expect(config.offsets_topic).to eq("mm2-offsets.source.internal")
    expect(config.offsets_kafka).to eq("bootstrap.servers" => "target:9092")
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
      offsets:
        topic: offsets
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
    "a missing offsets topic" => ->(s) { s["offsets"].delete("topic") },
    "offsets without bootstrap.servers" => ->(s) { s["offsets"]["kafka"] = {} },
    "no connectors" => ->(s) { s["connectors"] = [] },
    "a connector without a group" => ->(s) { s["connectors"][0].delete("group") },
    "a connector without a source cluster" => ->(s) { s["connectors"][0].delete("source") },
    "two connectors sharing a group" => ->(s) { s["connectors"] << s["connectors"][0].merge("name" => "other") },
    "a non-positive interval" => ->(s) { s["interval_seconds"] = 0 },
  }.each do |description, change|
    it "rejects #{description}" do
      broken = Marshal.load(Marshal.dump(settings)).tap(&change)

      expect { described_class.new(broken) }.to raise_error(Mm2CgSync::Config::Error)
    end
  end
end
