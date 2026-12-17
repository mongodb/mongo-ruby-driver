# frozen_string_literal: true

require 'time'

require_relative 'bson'
require_relative 'configuration'
require_relative 'multi_doc'
require_relative 'parallel'
require_relative 'single_doc'

module Mongo
  module DriverBench
    ALL = [ *BSON::ALL, *SingleDoc::ALL, *MultiDoc::ALL, *Parallel::ALL ].freeze

    BENCHES = {
      'BSONBench' => BSON::BENCH,
      'SingleBench' => SingleDoc::BENCH,
      'MultiBench' => MultiDoc::BENCH,
      'ParallelBench' => Parallel::BENCH,

      'ReadBench' => [
        SingleDoc::FindOneByID,
        MultiDoc::FindMany,
        MultiDoc::GridFS::Download,
        Parallel::LDJSON::Export,
        Parallel::GridFS::Download
      ].freeze,

      'WriteBench' => [
        SingleDoc::InsertOne::SmallDoc,
        SingleDoc::InsertOne::LargeDoc,
        MultiDoc::BulkInsert::SmallDoc,
        MultiDoc::BulkInsert::LargeDoc,
        MultiDoc::GridFS::Upload,
        Parallel::LDJSON::Import,
        Parallel::GridFS::Upload
      ].freeze
    }.freeze

    # A benchmark suite for running all benchmarks and aggregating (and
    # reporting) the results.
    #
    # @api private
    class Suite
      PERCENTILES = [ 10, 25, 50, 75, 90, 95, 98, 99 ].freeze

      # The name of the primary metric reported for every benchmark and
      # composite. Matches the name used by the other drivers.
      SCORE_METRIC = 'megabytes_per_second'

      def self.run!
        new.run
      end

      # Builds a single metric entry in the format expected by the Signal
      # Processing Service. The metadata drives how the change point detector
      # reports a shift: improvement_direction says which way is better.
      # Dimensionless counts (such as object allocations) omit measurement_unit.
      def self.metric(name, value, direction:, unit: nil)
        metadata = { 'improvement_direction' => direction }
        metadata['measurement_unit'] = unit if unit

        {
          'name' => name,
          'value' => value,
          'metadata' => metadata
        }
      end

      def run
        Configuration.check_jit!
        configuration.install!
        announce_configuration

        perf_data = []
        benches = Hash.new { |h, k| h[k] = [] }

        started_at = Time.now.utc

        tasks.each do |klass|
          result = run_benchmark(klass)
          perf_data << compile_perf_data(result)
          append_to_benchmarks(klass, result, benches)
        end

        # The composites average a fixed list of micro-benchmarks, so they are
        # only meaningful when every micro-benchmark ran. They are timestamped
        # with the span of the whole suite rather than of a single benchmark.
        perf_data += compile_benchmarks(benches, started_at, Time.now.utc) if tasks == ALL

        save_perf_data(perf_data)
        summarize_perf_data(perf_data)
      end

      # The micro-benchmarks to run.
      #
      # By default this is every micro-benchmark, but DRIVER_BENCH_TASKS
      # narrows it to those whose names contain one of a comma-separated list
      # of substrings (case-insensitive).
      #
      # @return [ Array<Class> ] the micro-benchmark classes to run.
      def tasks
        @tasks ||= begin
          patterns = ENV['DRIVER_BENCH_TASKS'].to_s.split(',').map { |p| p.strip.downcase }.reject(&:empty?)
          selected = ALL.select do |klass|
            patterns.empty? || patterns.any? { |pattern| klass.bench_name.downcase.include?(pattern) }
          end
          raise 'no micro-benchmarks match DRIVER_BENCH_TASKS' if selected.empty?

          (selected == ALL) ? ALL : selected.freeze
        end
      end

      private

      def configuration
        @configuration ||= Configuration.current
      end

      def announce_configuration
        puts format('===== DriverBench: %s =====', configuration.name)
        puts configuration.description
        puts RUBY_DESCRIPTION
        puts format('%d of %d micro-benchmarks', tasks.length, ALL.length) unless tasks == ALL
        puts
      end

      def run_benchmark(klass)
        print klass.bench_name, ': '
        $stdout.flush

        klass.new.run.tap do |result|
          puts format('%4.4g', result[:score])
        end
      end

      def compile_perf_data(result)
        percentile_data = PERCENTILES.map do |percentile|
          # Percentiles are wall-clock iteration times, so a smaller number is
          # an improvement -- the opposite of the throughput score.
          metric("time-#{percentile}%", result[:percentiles][percentile],
                 direction: 'down', unit: 'seconds')
        end
        per_op_data = result[:per_op].map do |name, value|
          unit = (name == 'allocs_per_op') ? nil : 'microseconds'
          metric(name, value, direction: 'down', unit: unit)
        end

        {
          'info' => {
            'test_name' => configuration.perf_test_name(result[:name]),
            'args' => {},
          },
          'created_at' => iso8601(result[:started_at]),
          'completed_at' => iso8601(result[:completed_at]),
          'metrics' => [
            score_metric(result[:score]),
            *percentile_data,
            *per_op_data
          ]
        }
      end

      # The primary metric for every benchmark, named to match the other
      # drivers (see the Node and Go implementations) so that the numbers are
      # comparable across the performance analytics backend.
      def score_metric(score)
        metric(SCORE_METRIC, score, direction: 'up', unit: 'megabytes_per_second')
      end

      def metric(name, value, direction:, unit: nil)
        self.class.metric(name, value, direction: direction, unit: unit)
      end

      def iso8601(time)
        (time || Time.now.utc).utc.iso8601
      end

      def append_to_benchmarks(klass, result, benches)
        BENCHES.each do |benchmark, list|
          benches[benchmark] << result[:score] if list.include?(klass)
        end
      end

      def compile_benchmarks(benches, started_at, completed_at)
        benches.each_key do |key|
          benches[key] = benches[key].sum / benches[key].length
        end

        benches['DriverBench'] = (benches['ReadBench'] + benches['WriteBench']) / 2

        benches.map do |bench, score|
          {
            'info' => {
              'test_name' => configuration.perf_test_name(bench),
              'args' => {}
            },
            'created_at' => iso8601(started_at),
            'completed_at' => iso8601(completed_at),
            'metrics' => [ score_metric(score) ]
          }
        end
      end

      def summarize_perf_data(data)
        puts format('===== Performance Results (%s) =====', configuration.name)
        data.each do |item|
          puts format('%s : %4.4g', item['info']['test_name'], item['metrics'][0]['value'])
          next unless item['metrics'].length > 1

          item['metrics'].each do |metric|
            next if metric['name'] == SCORE_METRIC

            puts format('  %s : %4.4g', metric['name'], metric['value'])
          end
        end
      end

      def save_perf_data(data, file_name: ENV['PERFORMANCE_RESULTS_FILE'] || 'results.json')
        File.write(file_name, data.to_json)
      end
    end
  end
end
