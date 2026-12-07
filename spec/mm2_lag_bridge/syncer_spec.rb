# frozen_string_literal: true

require "logger"
require "stringio"

RSpec.describe MM2LagBridge::Syncer do
  let(:log) { StringIO.new }

  # Stands in for a ConnectTopic: records updates, raises `error` if given, and takes `seconds` to load.
  def topic(error: nil, seconds: 0)
    Struct.new(:label, :updates, :error, :seconds) do
      def connected? = updates.positive?

      def update(deadline:)
        sleep seconds unless connected?
        self.updates += 1
        raise error if error
      end
    end.new("offsets on target", 0, error, seconds)
  end

  # Stands in for a GroupSync: counts syncs, each taking `seconds`.
  def group(seconds: 0)
    Struct.new(:syncs, :seconds) do
      def sync
        sleep seconds
        self.syncs += 1
      end
    end.new(0, seconds)
  end

  def syncer(topics: [], groups: [], halt_on_error: false)
    described_class.new(topics: topics, groups: groups, logger: Logger.new(log), halt_on_error: halt_on_error)
  end

  def run_for(syncer, seconds, interval_seconds:)
    thread = Thread.new { syncer.run(interval_seconds: interval_seconds) }
    sleep seconds
    syncer.stop
    thread.join(2)
    thread
  end

  it "updates every topic, then syncs every group" do
    topics = [topic, topic]
    groups = [group, group]

    2.times { syncer(topics: topics, groups: groups).sync }

    expect(topics.map(&:updates)).to eq([2, 2])
    expect(groups.map(&:syncs)).to eq([2, 2])
  end

  it "logs a topic it can't read and carries on with the rest" do
    healthy = topic
    groups = [group]

    syncer(topics: [topic(error: RuntimeError.new("unknown topic")), healthy], groups: groups).sync

    expect(log.string).to include("ERROR", "failed to read offsets on target", "unknown topic; retrying next pass")
    expect(healthy.updates).to eq(1)
    expect(groups.first.syncs).to eq(1)
  end

  it "keeps running, retrying a failing topic every pass, until stopped" do
    failing = topic(error: RuntimeError.new("can't reach the Connect cluster"))

    thread = run_for(syncer(topics: [failing]), 0.2, interval_seconds: 0.05)

    expect(thread).not_to be_alive
    expect(failing.updates).to be > 1
  end

  it "raises Halt on the first error when halt_on_error is set" do
    syncer = syncer(topics: [topic(error: RuntimeError.new("unknown topic"))], halt_on_error: true)

    expect { syncer.run(interval_seconds: 0.05) }.to raise_error(MM2LagBridge::Halt, /unknown topic/)
  end

  it "warns when a pass takes longer than the interval" do
    run_for(syncer(groups: [group(seconds: 0.1)]), 0.35, interval_seconds: 0.05)

    expect(log.string).to include("WARN", "longer than interval_seconds (0.05)")
  end

  it "doesn't warn about a slow pass that reads a topic in full" do
    run_for(syncer(topics: [topic(seconds: 0.1)], groups: [group]), 0.3, interval_seconds: 0.05)

    expect(log.string).not_to include("WARN")
  end
end
