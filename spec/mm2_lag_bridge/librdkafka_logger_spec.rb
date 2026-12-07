# frozen_string_literal: true

require "logger"
require "stringio"

RSpec.describe MM2LagBridge::LibrdkafkaLogger do
  let(:log) { StringIO.new }
  let(:logger) { described_class.new(Logger.new(log)) }

  it "logs librdkafka's errors as warnings" do
    logger.add(Logger::ERROR, "rdkafka: Connect to localhost:1 failed")

    expect(log.string).to include("WARN", "Connect to localhost:1 failed")
    expect(log.string).not_to include("ERROR")
  end

  it "keeps lower severities as they are" do
    logger.add(Logger::INFO, "rdkafka: hello")

    expect(log.string).to include("INFO", "hello")
  end

  it "keeps exceptions from rdkafka's callbacks as errors" do
    logger.error("Unhandled exception: RuntimeError - boom")

    expect(log.string).to include("ERROR", "boom")
  end
end
