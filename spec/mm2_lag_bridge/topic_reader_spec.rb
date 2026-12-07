# frozen_string_literal: true

RSpec.describe MM2LagBridge::TopicReader do
  def message(partition, offset)
    Fakes::Message.new(partition: partition, offset: offset, key: "k#{partition}-#{offset}", payload: "v#{offset}")
  end

  def records(reader, method, **args)
    seen = []
    reader.public_send(method, **args) { |key, value| seen << [key, value] }
    seen
  end

  it "assigns every partition from the beginning" do
    consumer = Fakes::Consumer.new
    described_class.new(consumer, "offsets", 3)

    expect(consumer.assignment.to_h["offsets"].map { |p| [p.partition, p.offset] })
      .to eq([[0, -2], [1, -2], [2, -2]])
  end

  it "catches up to each partition's end offset" do
    consumer = Fakes::Consumer.new(
      messages: [message(0, 0), message(1, 0), message(0, 1), message(0, 2)],
      watermarks: { 0 => 3, 1 => 1, 2 => 0 }
    )
    reader = described_class.new(consumer, "offsets", 3)

    expect(records(reader, :catch_up).map(&:first)).to eq(%w[k0-0 k1-0 k0-1 k0-2])
  end

  it "finishes catching up when the last offsets are records it never sees" do
    # Partition 0 ends at 3, but offset 2 is a transaction marker, so the consumer's position says it's done.
    consumer = Fakes::Consumer.new(messages: [message(0, 0), message(0, 1)], watermarks: { 0 => 3 },
                                   positions: { 0 => 3 })
    reader = described_class.new(consumer, "offsets", 1)

    expect(records(reader, :catch_up).size).to eq(2)
  end

  it "reads the records already fetched without waiting for more" do
    consumer = Fakes::Consumer.new(messages: [message(0, 5), message(0, 6)])
    reader = described_class.new(consumer, "offsets", 1)

    expect(records(reader, :read)).to eq([%w[k0-5 v5], %w[k0-6 v6]])
    expect(consumer.polls.last).to eq(0)
  end

  it "stops reading at the deadline" do
    consumer = Fakes::Consumer.new(messages: [message(0, 5)])
    reader = described_class.new(consumer, "offsets", 1)

    expect(records(reader, :read, deadline: 0)).to be_empty
  end
end
