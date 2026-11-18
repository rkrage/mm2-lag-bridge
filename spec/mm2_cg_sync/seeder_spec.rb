# frozen_string_literal: true

RSpec.describe Mm2CgSync::Seeder do
  let(:committer) { Fakes::Committer.new }
  let(:source) do
    Fakes::Source.new(
      committed: { "mm2-group" => { p(0) => 5 }, "mirrormaker-legacy" => { p(1) => 70 } },
      watermarks: { p(0) => [0, 10], p(1) => [40, 100], p(2) => [20, 80], p(3) => [7, 7] }
    )
  end

  def p(partition)
    Mm2CgSync::OffsetStore::SourcePartition.new("orders", partition)
  end

  def seeder
    described_class.new(source: source, committer: committer)
  end

  it "leaves partitions that already have an offset in the group alone" do
    result = seeder.seed(group: "mm2-group", partitions: [p(0)], reset_policy: "earliest")

    expect(result).to eq(p(0) => 5)
    expect(committer.commits).to be_empty
  end

  it "seeds the first offset still in the partition for earliest" do
    result = seeder.seed(group: "mm2-group", partitions: [p(0), p(2)], reset_policy: "earliest")

    expect(committer.commits).to eq([["mm2-group", { ["orders", 2] => 20 }]])
    expect(result).to eq(p(0) => 5, p(2) => 20)
  end

  it "doesn't seed a partition with records for latest, since where MM2 started isn't known" do
    result = seeder.seed(group: "mm2-group", partitions: [p(2)], reset_policy: "latest")

    expect(committer.commits).to be_empty
    expect(result).to be_empty
  end

  it "seeds an empty partition at its end for latest" do
    seeder.seed(group: "mm2-group", partitions: [p(3)], reset_policy: "latest")

    expect(committer.commits).to eq([["mm2-group", { ["orders", 3] => 7 }]])
  end

  it "seeds an empty partition at its end, so it shows no lag" do
    seeder.seed(group: "mm2-group", partitions: [p(3)], reset_policy: "earliest")

    expect(committer.commits).to eq([["mm2-group", { ["orders", 3] => 7 }]])
  end

  it "prefers MM2's start group over the reset policy" do
    seeder.seed(group: "mm2-group", partitions: [p(1), p(2)], reset_policy: "earliest", start_group: "mirrormaker-legacy")

    expect(committer.commits).to eq([["mm2-group", { ["orders", 1] => 70, ["orders", 2] => 20 }]])
  end

  it "doesn't seed for a reset policy of none" do
    result = seeder.seed(group: "mm2-group", partitions: [p(2)], reset_policy: "none")

    expect(committer.commits).to be_empty
    expect(result).to be_empty
  end
end
