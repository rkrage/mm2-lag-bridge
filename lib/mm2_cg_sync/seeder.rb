# frozen_string_literal: true

module Mm2CgSync
  # Gives a group a starting offset for partitions MM2 is assigned but hasn't committed yet, so lag tools can see them.
  # The offset is exactly where MM2 starts, or nothing, so the group stays accurate enough to resume MM2 from:
  # - start_group's committed offset, if it has one
  # - otherwise, for auto.offset.reset=earliest, the first offset still in the partition
  # - for latest, the end, but only if the partition is empty. Otherwise MM2 started at whatever the end was when its
  #   task started, which nothing records, so the partition is left out.
  # - for none, nothing: MM2 fails the task instead of starting.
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
      low, high = @source.watermarks(partition)
      case policy
      when "earliest" then low
      when "latest" then high if low == high
      end
    end
  end
end
