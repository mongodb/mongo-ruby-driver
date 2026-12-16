# frozen_string_literal: true

require 'json'
require 'time'
require 'tmpdir'

require_relative 'configuration'
require_relative 'suite'

module Mongo
  module DriverBench
    # Runs DriverBench micro-benchmarks under several driver configurations
    # and reports what each configuration costs relative to the baseline, as
    # the OpenTelemetry spec's Benchmarking section requires.
    #
    # OpenTelemetry can only be installed into a process once, and the
    # "api-only" configuration requires that the SDK was never loaded, so each
    # configuration is measured in its own subprocess.
    #
    # Configurations are run interleaved -- the whole set, then the whole set
    # again -- rather than one configuration to completion and then the next.
    # The quantity being measured is a difference between two configurations,
    # and a machine that slows down halfway through a run would otherwise put
    # all of one configuration's samples in the fast half and all of another's
    # in the slow half, which shows up as overhead that is not there. The
    # order is also rotated by one position each repetition, so that no
    # configuration always runs in the same slot.
    #
    # Parameterised by the environment:
    #
    #   CONFIGURATIONS  comma-separated configuration names (default: all)
    #   REPS            repetitions of the whole set (default 1)
    #   MONGODB_URI     server to benchmark
    #   DRIVER_BENCH_TASKS
    #                   the micro-benchmarks to run, as for Suite (default:
    #                   the two the spec requires)
    #   PERFORMANCE_RESULTS_FILE
    #                   where the combined results are written
    #   DRIVER_BENCH_MAX_ITERATIONS, DRIVER_BENCH_MIN_TIME
    #                   passed through to every run, see Base
    #   RUBY_YJIT_ENABLE
    #                   run with YJIT; fails if this ruby was built without it
    #
    # @api private
    class Comparison
      DEFAULT_TASKS = 'small doc insertone,find one by id'
      DEFAULT_RESULTS_FILE = 'perf-comparison.json'

      # Metrics carried from every child run into the comparison, with their
      # SPS direction and measurement unit. Each is reduced to its median
      # across repetitions.
      METRIC_SPECS = {
        Suite::SCORE_METRIC => %w[ up megabytes_per_second ],
        'wall_us_per_op' => %w[ down microseconds ],
        'cpu_us_per_op' => %w[ down microseconds ],
        'cpu_ex_gc_us_per_op' => %w[ down microseconds ],
        'gc_us_per_op' => %w[ down microseconds ],
        'allocs_per_op' => %w[ down objects ],
        'time-90%' => %w[ down seconds ],
        'time-99%' => %w[ down seconds ],
        'score_min' => %w[ up megabytes_per_second ],
        'score_max' => %w[ up megabytes_per_second ],
        'overhead_pct' => %w[ down percent ],
        'cpu_overhead_pct' => %w[ down percent ],
        'cpu_us_added_per_op' => %w[ down microseconds ],
        'cpu_ex_gc_overhead_pct' => %w[ down percent ],
        'cpu_ex_gc_us_added_per_op' => %w[ down microseconds ],
        'gc_us_added_per_op' => %w[ down microseconds ],
        'allocs_added_per_op' => %w[ down objects ]
      }.freeze

      CARRIED_METRICS = [
        Suite::SCORE_METRIC,
        'wall_us_per_op',
        'cpu_us_per_op',
        'cpu_ex_gc_us_per_op',
        'gc_us_per_op',
        'allocs_per_op',
        'time-90%',
        'time-99%'
      ].freeze

      TABLE_FORMAT = '%-22<task>s %-12<config>s %9<loss>s %15<spread>s %11<cpu>s %9<cpu_pct>s %9<gc>s %9<allocs>s'

      def self.run!
        new.run
      end

      def initialize(env = ENV)
        @env = env
        @reps = Integer(env['REPS'] || 1)
        @configurations = requested_configurations
        @samples = Hash.new { |hash, key| hash[key] = Hash.new { |h, k| h[k] = [] } }
      end

      # Runs every configuration, @reps times, and reports the comparison.
      #
      # @return [ String ] the summary table.
      def run
        raise 'the baseline configuration is required to compare against' unless
          @configurations.any?(&:baseline?)

        # Checked here as well as in every child, to fail before the first
        # of many long runs rather than inside it.
        Configuration.check_jit!

        started_at = Time.now.utc
        Dir.mktmpdir('driver-bench') do |dir|
          1.upto(@reps) do |rep|
            @configurations.rotate(rep - 1).each { |configuration| measure(configuration, rep, dir) }
          end
        end
        completed_at = Time.now.utc

        save_perf_data(compile_perf_data(started_at, completed_at))
        summarize
      end

      private

      def requested_configurations
        names = (@env['CONFIGURATIONS'] || '').split(',').map(&:strip).reject(&:empty?)
        return Configuration::ALL if names.empty?

        names.map { |name| Configuration[name] }
      end

      def baseline
        @baseline ||= @configurations.find(&:baseline?)
      end

      # Runs one configuration once, in its own process, and records the
      # metrics of every micro-benchmark it reported.
      def measure(configuration, rep, dir)
        results_file = File.join(dir, "#{configuration.name}-#{rep}.json")

        puts format("\n----- rep %d/%d: %s -----", rep, @reps, configuration.name)
        unless system(child_env(configuration, results_file), 'bundle', 'exec', 'rake', 'driver_bench:run')
          raise "configuration #{configuration.name} failed in rep #{rep}"
        end

        JSON.parse(File.read(results_file)).each do |entry|
          samples = @samples[[ configuration.task_name(entry['info']['test_name']), configuration.name ]]
          entry['metrics'].each do |metric|
            samples[metric['name']] << metric['value'] if CARRIED_METRICS.include?(metric['name'])
          end
        end
      end

      def child_env(configuration, results_file)
        {
          Configuration::ENV_VAR => configuration.name,
          'PERFORMANCE_RESULTS_FILE' => results_file,
          'DRIVER_BENCH_TASKS' => @env['DRIVER_BENCH_TASKS'] || DEFAULT_TASKS,
          'DRIVER_BENCH_PER_OP_METRICS' => '1'
        }
      end

      # The median of one metric across repetitions. Unlike the spec's
      # nearest-rank percentile, which suits its iteration counts, this
      # averages the middle two of an even number of repetitions: nearest
      # rank would always pick the lower one.
      def median(task, configuration, metric)
        values = @samples[[ task, configuration.name ]][metric].sort
        return nil if values.empty?

        mid = values.length / 2
        values.length.odd? ? values[mid] : (values[mid - 1] + values[mid]) / 2.0
      end

      def spread(task, configuration)
        values = @samples[[ task, configuration.name ]][Suite::SCORE_METRIC]
        return nil if values.empty?

        values.minmax
      end

      # Scores are throughput, so enabling a feature shows up as a loss.
      #
      # @return [ Float | nil ] the percentage of throughput given up,
      #   relative to the baseline.
      def loss_for(task, configuration)
        reference = median(task, baseline, Suite::SCORE_METRIC)
        score = median(task, configuration, Suite::SCORE_METRIC)
        return nil if reference.nil? || score.nil? || reference.zero?

        (reference - score) / reference * 100.0
      end

      # CPU time and allocations grow with cost, so the overhead is the
      # difference over the baseline.
      def added(task, configuration, metric)
        reference = median(task, baseline, metric)
        value = median(task, configuration, metric)
        return nil if reference.nil? || value.nil?

        value - reference
      end

      def cpu_overhead_pct(task, configuration, metric = 'cpu_us_per_op')
        reference = median(task, baseline, metric)
        delta = added(task, configuration, metric)
        return nil if delta.nil? || reference.zero?

        delta / reference * 100.0
      end

      def tasks
        @tasks ||= @samples.keys.map(&:first).uniq
      end

      def compile_perf_data(started_at, completed_at)
        created = started_at.utc.iso8601
        completed = completed_at.utc.iso8601

        tasks.flat_map do |task|
          @configurations.filter_map do |configuration|
            next if median(task, configuration, Suite::SCORE_METRIC).nil?

            {
              'info' => {
                'test_name' => configuration.perf_test_name(task),
                'args' => {}
              },
              'created_at' => created,
              'completed_at' => completed,
              'metrics' => metrics_for(task, configuration)
            }
          end
        end
      end

      def metrics_for(task, configuration)
        metrics = CARRIED_METRICS.filter_map do |name|
          build_metric(name, median(task, configuration, name))
        end
        min, max = spread(task, configuration)
        metrics << build_metric('score_min', min) << build_metric('score_max', max)
        return metrics if configuration.baseline?

        # The overheads are recorded as metrics of their own, rather than
        # left to be derived by comparing two time series later, so that
        # they can be watched for regressions directly and so that
        # host-to-host variation cancels out of them.
        {
          'overhead_pct' => loss_for(task, configuration),
          'cpu_overhead_pct' => cpu_overhead_pct(task, configuration),
          'cpu_us_added_per_op' => added(task, configuration, 'cpu_us_per_op'),
          'cpu_ex_gc_overhead_pct' => cpu_overhead_pct(task, configuration, 'cpu_ex_gc_us_per_op'),
          'cpu_ex_gc_us_added_per_op' => added(task, configuration, 'cpu_ex_gc_us_per_op'),
          'gc_us_added_per_op' => added(task, configuration, 'gc_us_per_op'),
          'allocs_added_per_op' => added(task, configuration, 'allocs_per_op')
        }.each do |name, value|
          entry = build_metric(name, value)
          metrics << entry if entry
        end
        metrics
      end

      def build_metric(name, value)
        return nil if value.nil?

        direction, unit = METRIC_SPECS.fetch(name)
        Suite.metric(name, value, direction: direction, unit: unit)
      end

      def save_perf_data(data, file_name: @env['PERFORMANCE_RESULTS_FILE'] || DEFAULT_RESULTS_FILE)
        File.write(file_name, data.to_json)
      end

      def summarize
        lines = [ format("\n===== Configuration comparison (%d rep%s, median) =====",
                         @reps, (@reps == 1) ? '' : 's') ]
        lines << 'loss: throughput given up vs off; spread: min-max MB/s across reps; ' \
                 'cpu: CPU us added per op, excluding GC where reported; gc: GC us added per op; ' \
                 'allocs: objects added per op'
        lines << ''
        lines << format(TABLE_FORMAT,
                        task: 'micro-benchmark', config: 'config', loss: 'loss %', spread: 'spread MB/s',
                        cpu: 'cpu us/op', cpu_pct: 'cpu %', gc: 'gc us/op', allocs: 'allocs')
        tasks.each do |task|
          @configurations.reject(&:baseline?).each { |configuration| lines << row(task, configuration) }
        end

        lines.join("\n")
      end

      def row(task, configuration)
        min, max = spread(task, configuration)

        format(TABLE_FORMAT,
               task: task, config: configuration.name,
               loss: signed(loss_for(task, configuration)),
               spread: min ? format('%.4g-%.4g', min, max) : 'n/a',
               cpu: signed(added(task, configuration, cpu_metric(task))),
               cpu_pct: signed(cpu_overhead_pct(task, configuration, cpu_metric(task))),
               gc: signed(added(task, configuration, 'gc_us_per_op')),
               allocs: signed(added(task, configuration, 'allocs_per_op'), '%+.0f'))
      end

      # CPU time excluding GC where the runtime reports GC time, total CPU
      # time otherwise.
      def cpu_metric(task)
        median(task, baseline, 'cpu_ex_gc_us_per_op') ? 'cpu_ex_gc_us_per_op' : 'cpu_us_per_op'
      end

      def signed(value, pattern = '%+.2f')
        value.nil? ? 'n/a' : format(pattern, value)
      end
    end
  end
end
