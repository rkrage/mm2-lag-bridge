# frozen_string_literal: true

module Mm2LagBridge
  # Gives a group a starting offset for partitions MM2 is assigned but hasn't committed yet, so lag tools can see them.
  # It only seeds an offset that's exactly where MM2 starts, so a deployment resuming from the group behaves just as
  # it would without the seed:
  # - start_group's committed offset, if it has one
  # - otherwise, for auto.offset.reset=earliest, the first offset still in the partition
  # - for latest or none, nothing. With latest, MM2 starts at whatever the end was when its task started, which
  #   nothing records; with none, it fails the task.
  class Seeder
    def initialize(source:, committer:)
      @source = source
      @committer = committer
    end

    # Returns { partition => offset } for the partitions that now have an offset in the group, whether already
    # committed or seeded here.
    def seed(group:, partitions:, reset_policy:, start_group: nil)
      existing = @source.committed(group, partitions)
      missing = partitions.to_a - existing.keys
      return existing if missing.empty?

      started = start_group && start_group != group ? @source.committed(start_group, missing) : {}
      seeded = missing.each_with_object({}) do |partition, offsets|
        offset = started[partition] || reset_offset(partition, reset_policy)
        offsets[partition] = offset if offset
      end
      @committer.commit(group, seeded) unless seeded.empty?

      existing.merge(seeded)
    end

    private

    def reset_offset(partition, policy)
      @source.watermarks(partition).first if policy == "earliest"
    end
  end
end
