# frozen_string_literal: true

require "spec_helper"

RSpec.describe "Local disk caches" do
  around do |example|
    Dir.mktmpdir("slatedb-cache-test") do |dir|
      @dir = dir
      @url = "file://#{dir}/store"
      example.run
    end
  end

  after { GC.start }

  let(:entries) { { "alpha" => "a" * 9000, "omega" => "z" * 7000 } }

  before do
    SlateDb::Database.open("db", url: @url) do |db|
      entries.each { |key, value| db.put(key, value) }
      db.flush(flush_type: :memtable)
    end
  end

  it "shares a hybrid cache across writer and reader and reads flushed disk blocks" do
    cache = SlateDb::HybridCache.new(
      directory: "#{@dir}/cache",
      memory_capacity: 1024 * 1024,
      disk_capacity: 8 * 1024 * 1024
    )

    begin
      SlateDb::Reader.open("db", url: @url, cache: cache, follow_latest: true) do |reader|
        SlateDb::Database.open("db", url: @url, cache: cache) do |db|
          expect(db.scan("a").to_a).to eq(entries.to_a)
        end
        expect(reader.scan("a").to_a).to eq(entries.to_a)
        entries.each { |key, value| expect(reader.get(key)).to eq(value) }
        expect(cache.flush).to be_nil

        FileUtils.mv("#{@dir}/store/db/compacted", "#{@dir}/hidden-ssts")
        begin
          entries.each { |key, value| expect(reader.get(key)).to eq(value) }
        ensure
          FileUtils.mv("#{@dir}/hidden-ssts", "#{@dir}/store/db/compacted")
        end
      end
    ensure
      cache.close
    end

    expect(cache.close).to be_nil
    expect { cache.flush }.to raise_error(SlateDb::ClosedError)
    expect { SlateDb::Reader.open("db", url: @url, cache: cache) }.to raise_error(SlateDb::ClosedError)
    expect { SlateDb::Database.open("db", url: @url, cache: cache) }.to raise_error(SlateDb::ClosedError)
  end

  it "mirrors whole SSTs for writers and readers without relying on remote SST reads" do
    mirror = SlateDb::ObjectStoreMirror.new(
      url: @url,
      directory: "#{@dir}/mirror",
      download_concurrency: 2,
      max_retries: 0
    )

    SlateDb::Database.open("db", mirror: mirror) do |db|
      db.put("middle", "new")
      db.flush(flush_type: :memtable)
    end
    expected = [entries.to_a.first, %w[middle new], entries.to_a.last]

    SlateDb::Reader.open("db", mirror: mirror, follow_latest: true) do |reader|
      FileUtils.mv("#{@dir}/store/db/compacted", "#{@dir}/hidden-ssts")
      begin
        expect(reader.scan("a").to_a).to eq(expected)
      ensure
        FileUtils.mv("#{@dir}/hidden-ssts", "#{@dir}/store/db/compacted")
      end
    end

    expect do
      SlateDb::ObjectStoreMirror.new(url: @url, directory: "#{@dir}/mirror")
    end.to raise_error(SlateDb::UnavailableError)

    [SlateDb::Database, SlateDb::Reader].each do |type|
      expect { type.open("db", url: @url, mirror: mirror) }
        .to raise_error(SlateDb::InvalidArgumentError, /mutually exclusive/)
    end
  end

  it "rejects invalid cache capacities and mirror concurrency" do
    [0, (1024 * 1024) - 1].each do |capacity|
      expect do
        SlateDb::HybridCache.new(directory: "#{@dir}/cache", disk_capacity: capacity)
      end.to raise_error(SlateDb::InvalidArgumentError)
    end
    expect do
      SlateDb::HybridCache.new(directory: "#{@dir}/cache", memory_capacity: 0)
    end.to raise_error(SlateDb::InvalidArgumentError)
    expect do
      SlateDb::ObjectStoreMirror.new(url: @url, directory: "#{@dir}/mirror", download_concurrency: 0)
    end.to raise_error(SlateDb::InvalidArgumentError)
  end
end
