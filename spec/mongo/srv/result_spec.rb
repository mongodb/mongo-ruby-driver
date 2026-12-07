# frozen_string_literal: true

require 'lite_spec_helper'

describe Mongo::Srv::Result do
  let(:result) do
    described_class.new('bar.com')
  end

  describe '#add_record' do
    context 'when incoming hostname is in mixed case' do
      let(:record) do
        double('record').tap do |record|
          allow(record).to receive(:target).and_return('FOO.bar.COM')
          allow(record).to receive(:port).and_return(42)
          allow(record).to receive(:ttl).and_return(1)
        end
      end

      it 'stores hostname in lower case' do
        result.add_record(record)
        expect(result.address_strs).to eq([ 'foo.bar.com:42' ])
      end
    end

    context 'when validating against a configured suffix' do
      it 'accepts a reserved single-label suffix' do
        result = described_class.new('cluster.localhost', srv_allowed_hosts_suffix: 'localhost')
        record = double('record', target: 'db.cluster.localhost', port: 42, ttl: 1)

        result.add_record(record)

        expect(result.address_strs).to eq([ 'db.cluster.localhost:42' ])
      end

      it 'converts a Unicode suffix to an A-label' do
        result = described_class.new('cluster.example.org', srv_allowed_hosts_suffix: '.公司.cn')
        record = double('record', target: 'db.公司.cn', port: 42, ttl: 1)

        result.add_record(record)

        expect(result.address_strs).to eq([ 'db.xn--55qx5d.cn:42' ])
      end

      it 'strips long runs of leading and trailing dots' do
        dots = '.' * 10_000
        result = described_class.new(
          'cluster.example.org',
          srv_allowed_hosts_suffix: "#{dots}example.net#{dots}"
        )
        record = double('record', target: 'db.example.net', port: 42, ttl: 1)

        result.add_record(record)

        expect(result.address_strs).to eq([ 'db.example.net:42' ])
      end
    end

    context 'when using a custom host validator' do
      it 'passes the normalized A-label hostname and uses the callback as the complete verdict' do
        validated_hosts = []
        validator = lambda { |host|
          validated_hosts << host
          true
        }
        result = described_class.new('blogs.example.com', srv_host_validator: validator)
        record = double('record', target: 'CLUSTER!.公司.CN.', port: 42, ttl: 1)

        result.add_record(record)

        expect(validated_hosts).to eq([ 'cluster!.xn--55qx5d.cn' ])
        expect(result.address_strs).to eq([ 'cluster!.xn--55qx5d.cn:42' ])
      end

      it 'keeps callback-approved hostnames and ports separate from address parsing' do
        [ '/tmp/mongodb.sock/db.example.com', 'evil:123.example.com' ].each do |host|
          result = described_class.new('blogs.example.com', srv_host_validator: ->(_hostname) { true })
          record = double('record', target: host, port: 27_017, ttl: 1)

          result.add_record(record)

          address = result.addresses.first
          expect(address.host).to eq(host)
          expect(address.port).to eq(27_017)
          expect(address.to_s).to eq("#{host}:27017") unless host.include?(':')
        end
      end

      it 'rejects a host when the callback returns false' do
        result = described_class.new('blogs.example.com', srv_host_validator: ->(_host) { false })
        record = double('record', target: 'cluster.example.com', port: 42, ttl: 1)

        expect { result.add_record(record) }.to raise_error(Mongo::Error::MismatchedDomain)
      end

      it 'rejects a non-boolean callback result' do
        result = described_class.new('blogs.example.com', srv_host_validator: ->(_host) { 'true' })
        record = double('record', target: 'cluster.example.com', port: 42, ttl: 1)

        expect { result.add_record(record) }.to raise_error(Mongo::Error::MismatchedDomain)
      end

      it 'wraps an exception raised by the callback' do
        callback_error = RuntimeError.new('callback failure')
        result = described_class.new('blogs.example.com', srv_host_validator: ->(_host) { raise callback_error })
        record = double('record', target: 'cluster.example.com', port: 42, ttl: 1)

        expect { result.add_record(record) }.to raise_error(Mongo::Error::MismatchedDomain) { |error|
          expect(error.cause).to be(callback_error)
        }
      end
    end

    context 'when the returned hostname contains an invalid label' do
      let(:record) do
        double('record', target: 'cluster!.bar.com', port: 42, ttl: 1)
      end

      it 'rejects the hostname without a custom validator' do
        expect { result.add_record(record) }.to raise_error(Mongo::Error::MismatchedDomain)
      end
    end

    context 'when the query and returned hostnames contain Unicode labels' do
      let(:result) { described_class.new('cluster.example.公司.cn') }
      let(:record) do
        double('record', target: 'db.example.公司.cn', port: 42, ttl: 1)
      end

      it 'converts both to A-labels before validating and storing the result' do
        result.add_record(record)

        expect(result.address_strs).to eq([ 'db.example.xn--55qx5d.cn:42' ])
      end
    end

    example_srv_names = [ 'i-love-rb', 'i-love-rb.mongodb', 'i-love-ruby.mongodb.io' ]
    example_host_names = [
      'rb-00.i-love-rb',
      'rb-00.i-love-rb.mongodb',
      'i-love-ruby-00.mongodb.io'
    ]
    example_host_names_that_do_not_match_parent = [
      'rb-00.i-love-rb-a-little',
      'rb-00.i-love-rb-a-little.mongodb',
      'i-love-ruby-00.evil-mongodb.io'
    ]

    (0..2).each do |i|
      context "when srvName has #{i + 1} part#{'s' if i != 0}" do
        let(:srv_name) { example_srv_names[i] }
        let(:host_name) { example_host_names[i] }
        let(:mismatched_host_name) { example_host_names_that_do_not_match_parent[i] }

        context 'when address does not match parent domain' do
          let(:record) do
            double('record').tap do |record|
              allow(record).to receive(:target).and_return(mismatched_host_name)
              allow(record).to receive(:port).and_return(42)
              allow(record).to receive(:ttl).and_return(1)
            end
          end

          it 'raises MismatchedDomain error' do
            expect do
              result = described_class.new(srv_name)
              result.add_record(record)
            end.to raise_error(Mongo::Error::MismatchedDomain)
          end
        end

        context 'when address matches parent domain' do
          let(:record) do
            double('record').tap do |record|
              allow(record).to receive(:target).and_return(host_name)
              allow(record).to receive(:port).and_return(42)
              allow(record).to receive(:ttl).and_return(1)
            end
          end

          it 'adds the record' do
            result = described_class.new(srv_name)
            result.add_record(record)

            expect(result.address_strs).to eq([ host_name + ':42' ])
          end
        end

        if i < 2
          context 'when the address is less than 3 parts' do
            let(:record) do
              double('record').tap do |record|
                allow(record).to receive(:target).and_return(srv_name)
                allow(record).to receive(:port).and_return(42)
                allow(record).to receive(:ttl).and_return(1)
              end
            end

            it 'does not accept address if it does not contain an extra domain level' do
              expect do
                result = described_class.new(srv_name)
                result.add_record(record)
              end.to raise_error(Mongo::Error::MismatchedDomain)
            end
          end
        end
      end
    end
  end

  describe 'TTL tracking' do
    it 'tracks the minimum TTL as records are added' do
      [ 5, 2, 4 ].each do |ttl|
        record = double('record', target: "db#{ttl}.bar.com", port: 27_017, ttl: ttl)
        result.add_record(record)
      end

      expect(result.min_ttl).to eq(2)
    end

    it 'recomputes the minimum from retained records after sampling' do
      [ 5, 2, 4 ].each do |ttl|
        record = double('record', target: "db#{ttl}.bar.com", port: 27_017, ttl: ttl)
        result.add_record(record)
      end

      result.sample_hosts!(2)

      retained_ttls = result.addresses.map do |address|
        address.host.split('.').first.delete_prefix('db').to_i
      end
      expect(result.min_ttl).to eq(retained_ttls.min)
    end
  end

  describe '#normalize_hostname' do
    let(:actual) do
      result.send(:normalize_hostname, hostname)
    end

    context 'when hostname is in mixed case' do
      let(:hostname) { 'FOO.bar.COM' }

      it 'converts to lower case' do
        expect(actual).to eq('foo.bar.com')
      end
    end

    context 'when hostname has one trailing dot' do
      let(:hostname) { 'foo.' }

      it 'removes the trailing dot' do
        expect(actual).to eq('foo')
      end
    end

    context 'when hostname has multiple trailing dots' do
      let(:hostname) { 'foo..' }

      it 'removes exactly one trailing dot' do
        expect(actual).to eq('foo.')
      end
    end
  end
end
