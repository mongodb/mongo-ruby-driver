# frozen_string_literal: true

require 'lite_spec_helper'

describe Mongo::Srv::Resolver do
  describe '#get_records' do
    let(:hostname) { 'foo.example.com' }
    let(:srv_query) { '_mongodb._tcp.' + hostname }

    let(:mismatched_record) do
      double('record').tap do |record|
        allow(record).to receive(:target).and_return('evil.attacker.tld')
        allow(record).to receive(:port).and_return(27_017)
        allow(record).to receive(:ttl).and_return(1)
      end
    end

    let(:dns_resolver) do
      instance_double(Resolv::DNS).tap do |dns|
        allow(dns).to receive(:timeouts=)
      end
    end

    before do
      allow(Resolv::DNS).to receive(:new).and_return(dns_resolver)
    end

    context 'when raise_on_invalid is false and a mismatched-domain record is returned' do
      let(:resolver) { described_class.new(raise_on_invalid: false) }

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return([ mismatched_record ])
      end

      it 'does not raise and logs a warning' do
        expect(resolver).to receive(:log_warn).at_least(:once)
        expect { resolver.get_records(hostname) }.not_to raise_error
      end
    end

    context 'when raise_on_invalid is false and no records are returned' do
      let(:resolver) { described_class.new(raise_on_invalid: false) }

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return([])
      end

      it 'does not raise NoSRVRecords' do
        allow(resolver).to receive(:log_warn)
        expect { resolver.get_records(hostname) }.not_to raise_error
      end
    end

    context 'when raise_on_invalid is true (default) and a mismatched-domain record is returned' do
      let(:resolver) { described_class.new }

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return([ mismatched_record ])
      end

      it 'raises MismatchedDomain' do
        expect { resolver.get_records(hostname) }
          .to raise_error(Mongo::Error::MismatchedDomain)
      end
    end

    context 'when raise_on_invalid is true (default) and no records are returned' do
      let(:resolver) { described_class.new }

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return([])
      end

      it 'raises NoSRVRecords' do
        expect { resolver.get_records(hostname) }
          .to raise_error(Mongo::Error::NoSRVRecords)
      end
    end

    context 'when polling and a custom validator rejects an SRV record' do
      let(:resolver) { described_class.new(raise_on_invalid: false) }
      let(:record) do
        double('record', target: 'cluster.evil.com', port: 27_017, ttl: 1)
      end

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return([ record ])
      end

      it 'does not add the host or raise when the callback returns false' do
        expect(resolver).to receive(:log_warn).at_least(:once)

        result = resolver.get_records(hostname, srv_host_validator: ->(_host) { false })

        expect(result).to be_empty
      end

      it 'treats a callback exception as a rejected host without raising' do
        expect(resolver).to receive(:log_warn).at_least(:once)
        validator = ->(_host) { raise 'callback failure' }

        result = resolver.get_records(hostname, srv_host_validator: validator)

        expect(result).to be_empty
      end

      it 'treats a non-boolean callback result as a rejected host without raising' do
        expect(resolver).to receive(:log_warn).at_least(:once)

        result = resolver.get_records(hostname, srv_host_validator: ->(_host) { 'true' })

        expect(result).to be_empty
      end
    end

    context 'when srv_max_hosts limits callback-validated records' do
      let(:resolver) { described_class.new }
      let(:records) do
        [
          double('record', target: 'one.evil.com', port: 27_017, ttl: 1),
          double('record', target: 'two.evil.com', port: 27_018, ttl: 2),
        ]
      end

      before do
        allow(dns_resolver).to receive(:getresources)
          .with(srv_query, Resolv::DNS::Resource::IN::SRV)
          .and_return(records)
      end

      it 'calls the validator once for each SRV record' do
        validated_hosts = []
        validator = lambda { |host|
          validated_hosts << host
          true
        }

        result = resolver.get_records(hostname, nil, 1, srv_host_validator: validator)

        expect(validated_hosts).to eq([ 'one.evil.com', 'two.evil.com' ])
        expect(result.address_strs.length).to eq(1)
      end
    end

    context 'when the DNS resolver raises a system call error' do
      let(:resolver) { described_class.new }

      before do
        allow(dns_resolver).to receive(:getresources)
          .and_raise(Errno::ECONNREFUSED.new("Connection refused for #{hostname}"))
      end

      it 'preserves the class and errno with a safe message and no cause' do
        expect { resolver.get_records(hostname) }
          .to raise_error(Errno::ECONNREFUSED) { |error|
            expect(error.errno).to eq(Errno::ECONNREFUSED::Errno)
            expect(error.message).to include('The DNS query failed (Errno::ECONNREFUSED)')
            expect(error.message).not_to include(hostname)
            expect(error.cause).to be_nil
          }
      end
    end
  end
end
