# frozen_string_literal: true

module MM2LagBridge
  # Gives a group a starting offset for partitions MM2 is assigned but hasn't committed yet, so lag tools can see them.
  # It only does so when the start is certain: the group has no offset, and MM2 will start at the first offset still in
  # the partition (auto.offset.reset=earliest, with no other group to start from). Otherwise it leaves the group alone.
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
      return existing if missing.empty? || reset_policy != "earliest" || (start_group && start_group != group)

      seeded = missing.to_h { |partition| [partition, @source.watermarks(partition).first] }
      @committer.commit(group, seeded)
      existing.merge(seeded)
    end
  end
end
