# frozen_string_literal: true

module MM2LagBridge
  # One of Kafka Connect's topics and the store built from it. It connects on first use and reads the whole topic, then
  # reads what's new on each update. After a failure it disconnects, so the next update reconnects and reads the whole
  # topic again: a cluster or topic that's unavailable is retried every pass.
  class ConnectTopic
    attr_reader :label, :store

    # connect: returns a TopicReader. store_class: OffsetStore or ConfigsStore.
    def initialize(label:, store_class:, connect:)
      @label = label
      @store_class = store_class
      @connect = connect
    end

    # Whether the topic has been read in full at least once, so its store is complete (if possibly behind).
    def ready? = !@store.nil?

    def connected? = !@reader.nil?

    def update(deadline:)
      if connected?
        @reader.read(deadline: deadline) { |key, value| @store.apply(key, value) }
      else
        load
      end
    rescue StandardError
      close
      raise
    end

    def close
      @reader&.close
      @reader = nil
    end

    private

    # Reads the whole topic into a new store, and only then replaces the current one, so a failed read never leaves a
    # store with older records applied over newer ones.
    def load
      @reader = @connect.call
      fresh = @store_class.new
      @reader.catch_up { |key, value| fresh.apply(key, value) }
      @store = fresh
    end
  end
end
