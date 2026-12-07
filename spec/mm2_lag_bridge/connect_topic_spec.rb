# frozen_string_literal: true

RSpec.describe MM2LagBridge::ConnectTopic do
  # Records what it's given, in place of an OffsetStore or ConfigsStore.
  let(:store_class) do
    Class.new do
      attr_reader :records

      def initialize = @records = []
      def apply(key, value) = @records << [key, value]
    end
  end

  # Hands out the given readers (or raises the given errors) one connection at a time.
  def topic(*connections)
    described_class.new(label: "offsets on target", store_class: store_class, connect: lambda {
      connection = connections.shift
      connection.is_a?(Exception) ? raise(connection) : connection
    })
  end

  it "connects and reads the whole topic first, then what's new" do
    reader = Fakes::Reader.new([%w[k1 v1]], [%w[k2 v2]])
    topic = topic(reader)
    expect(topic).not_to be_ready

    2.times { topic.update(deadline: Float::INFINITY) }

    expect(topic).to be_ready
    expect(reader.reads).to eq(%i[catch_up read])
    expect(topic.store.records).to eq([%w[k1 v1], %w[k2 v2]])
  end

  it "retries connecting on the next update after a failure" do
    topic = topic(RuntimeError.new("unknown topic"), Fakes::Reader.new([%w[k1 v1]]))

    expect { topic.update(deadline: Float::INFINITY) }.to raise_error("unknown topic")
    expect(topic).not_to be_ready

    topic.update(deadline: Float::INFINITY)
    expect(topic.store.records).to eq([%w[k1 v1]])
  end

  it "after a read fails, reads the whole topic again into a new store, keeping the old one until that's done" do
    failing = Fakes::Reader.new([%w[k1 v1]])
    def failing.read(deadline:)
      raise "connection lost"
    end
    half_read = Fakes::Reader.new
    def half_read.catch_up
      yield "k1", "v1"
      raise "connection lost again"
    end
    topic = topic(failing, half_read, Fakes::Reader.new([%w[k1 v1], %w[k2 v2]]))

    topic.update(deadline: Float::INFINITY)
    old_store = topic.store
    expect { topic.update(deadline: Float::INFINITY) }.to raise_error("connection lost")
    expect(failing.closed).to be(true)
    expect { topic.update(deadline: Float::INFINITY) }.to raise_error("connection lost again")
    expect(topic.store).to be(old_store)

    topic.update(deadline: Float::INFINITY)
    expect(topic.store.records).to eq([%w[k1 v1], %w[k2 v2]])
  end
end
