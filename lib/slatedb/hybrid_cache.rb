# frozen_string_literal: true

module SlateDb
  class HybridCache
    def self.new(directory:, memory_capacity: 64 * 1024 * 1024, disk_capacity: 1024 * 1024 * 1024)
      _new(directory, memory_capacity, disk_capacity)
    end
  end
end
