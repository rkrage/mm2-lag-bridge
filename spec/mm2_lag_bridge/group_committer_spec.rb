# frozen_string_literal: true

RSpec.describe MM2LagBridge::GroupCommitter do
  def source(topic, partition)
    MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  it "commits offsets grouped by topic" do
    admin = Fakes::Admin.new

    described_class.new(admin).commit("mm2-group", source("orders", 0) => 42, source("orders", 1) => 7,
                                                   source("users", 0) => 3)

    expect(admin.calls).to eq([["mm2-group", { "orders" => { 0 => 42, 1 => 7 }, "users" => { 0 => 3 } }]])
  end

  it "raises GroupNotEmpty when the group has active members" do
    admin = Fakes::Admin.new(raise: Rdkafka::RdkafkaError.new(25))

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(MM2LagBridge::GroupCommitter::GroupNotEmpty, /mm2-group has active members/)
  end

  it "raises GroupNotEmpty when a partition is rejected for an unknown member" do
    admin = Fakes::Admin.new(errors: { ["orders", 0] => Rdkafka::RdkafkaError.new(25) })

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(MM2LagBridge::GroupCommitter::GroupNotEmpty)
  end

  it "raises the coordinator error when a partition is rejected because the coordinator isn't ready" do
    admin = Fakes::Admin.new(errors: { ["orders", 0] => Rdkafka::RdkafkaError.new(16) })

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(Rdkafka::RdkafkaError) { |e| expect(e.code).to eq(:not_coordinator) }
  end

  it "lets other request errors through" do
    admin = Fakes::Admin.new(raise: Rdkafka::RdkafkaError.new(15))

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(Rdkafka::RdkafkaError)
  end

  it "raises when any partition fails" do
    admin = Fakes::Admin.new(errors: { ["orders", 1] => Rdkafka::RdkafkaError.new(3) })

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1, source("orders", 1) => 2) }
      .to raise_error(MM2LagBridge::GroupCommitter::Error, /orders-1/)
  end
end
