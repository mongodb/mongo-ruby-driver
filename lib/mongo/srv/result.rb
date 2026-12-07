# frozen_string_literal: true

# Copyright (C) 2017-2020 MongoDB Inc.
#
# Licensed under the Apache License, Version 2.0 (the 'License');
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an 'AS IS' BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

module Mongo
  module Srv
    # SRV record lookup result.
    #
    # Contains server addresses that the query resolved to, and minimum TTL
    # of the DNS records.
    #
    # @api private
    class Result
      include Address::Validator

      # @return [ String ] MISMATCHED_DOMAINNAME Error message indicating that an SRV
      #   record found does not match the domain of a hostname. The names are not
      #   included: during initial parsing the hostname may contain text the user
      #   intended as part of a credential.
      MISMATCHED_DOMAINNAME = 'Parent domain name in SRV record result does not match ' +
                              'that of the hostname'

      # @return [ Array<String> ] Allowed single-label suffixes accepted for private or special use.
      ALLOWED_SINGLE_LABEL_SUFFIXES = %w[
        test localhost invalid example local internal corp home mail
      ].freeze

      # Normalizes and validates a configured SRV host suffix.
      #
      # @param [ String | nil ] suffix The configured suffix.
      # @return [ String | nil ] The normalized suffix.
      # @api private
      def self.normalize_allowed_hosts_suffix(suffix)
        return if suffix.nil?

        unless suffix.is_a?(String)
          raise ArgumentError, 'srvAllowedHostsSuffix must be a string'
        end

        suffix_bytes = suffix.bytes
        start_index = suffix_bytes.index { |byte| byte != 0x2e }
        raise ArgumentError, 'srvAllowedHostsSuffix must not be empty' unless start_index

        end_index = suffix_bytes.rindex { |byte| byte != 0x2e }
        suffix = suffix.byteslice(start_index..end_index)
        suffix = IDNA.to_ascii(suffix).tr('A-Z', 'a-z')
        labels = suffix.split('.', -1)
        if labels.length < 2 && !ALLOWED_SINGLE_LABEL_SUFFIXES.include?(suffix)
          raise ArgumentError, 'srvAllowedHostsSuffix must contain at least two labels'
        end

        ".#{suffix}"
      end

      # @return [ String ] query_hostname The hostname pointing to the DNS records.
      attr_reader :query_hostname

      # @return [ Array<String> ] address_strs The host strings of the SRV records
      #   for the query hostname.
      attr_reader :address_strs

      # @return [ Array<Address> ] addresses The structured addresses of the SRV records.
      attr_reader :addresses

      # @return [ Integer | nil ] min_ttl The smallest TTL found among the
      #   records (or nil if no records have been added).
      attr_accessor :min_ttl

      # Create a new object to keep track of the SRV records of the hostname.
      #
      # @param [ String ] hostname The hostname pointing to the DNS records.
      # @option srv_allowed_hosts_suffix [ String | nil ] A configured domain suffix
      #   to use instead of the suffix inferred from the query hostname.
      # @option srv_host_validator [ Proc | nil ] A callback that decides whether
      #   each normalized SRV hostname is allowed.
      def initialize(hostname, srv_allowed_hosts_suffix: nil, srv_host_validator: nil)
        @query_hostname = hostname
        @normalized_query_hostname = normalize_hostname(hostname)
        @srv_allowed_hosts_suffix = self.class.normalize_allowed_hosts_suffix(srv_allowed_hosts_suffix)
        @srv_host_validator = srv_host_validator
        if !@srv_host_validator.nil? && !@srv_host_validator.respond_to?(:call)
          raise ArgumentError, 'srvHostValidator must be a callable'
        end
        if !@srv_allowed_hosts_suffix.nil? && !@srv_host_validator.nil?
          raise ArgumentError, 'srvAllowedHostsSuffix and srvHostValidator are mutually exclusive'
        end

        @address_strs = []
        @addresses = []
        @record_ttls = []
        @min_ttl = nil
      end

      # Checks whether there are any records.
      #
      # @return [ Boolean ] Whether or not there are any records.
      def empty?
        @address_strs.empty?
      end

      # Randomly limits the result to the requested number of validated hosts.
      #
      # @param [ Integer ] count Number of records to keep.
      def sample_hosts!(count)
        indexes = (0...@address_strs.length).to_a.sample(count)
        @address_strs = indexes.map { |index| @address_strs[index] }
        @addresses = indexes.map { |index| @addresses[index] }
        @record_ttls = indexes.map { |index| @record_ttls[index] }
        @min_ttl = @record_ttls.min
      end

      # Adds a new record.
      #
      # @param [ Resolv::DNS::Resource ] record An SRV record found for the hostname.
      def add_record(record)
        record_host = normalize_hostname(record.target.to_s)
        port = record.port
        if @srv_host_validator.nil?
          validate_hostname!(record_host)
          validate_hostname_labels!(record_host)
          if @srv_allowed_hosts_suffix
            validate_allowed_suffix!(record_host)
          else
            validate_same_origin!(record_host)
          end
        else
          validate_with_callback!(record_host)
        end
        address = Address.from_host_port(record_host, port)
        @addresses << address
        @address_strs << address.to_s
        @record_ttls << record.ttl
        @min_ttl = @min_ttl ? [ @min_ttl, record.ttl ].min : record.ttl

        nil
      end

      private

      # Transforms the provided hostname to simplify its validation later on.
      #
      # This method is used during initial DNS seed list discovery and SRV
      # monitoring. It normalizes IDNs but does not apply the hostname label
      # requirement, which depends on the configured validation option.
      #
      # - Removes one trailing dot.
      # - Converts Unicode labels to A-labels.
      # - Normalizes the resulting ASCII hostname to lowercase.
      #
      # @param [ String ] host Hostname to transform.
      def normalize_hostname(host)
        host = host.delete_suffix('.')
        IDNA.to_ascii(host).tr('A-Z', 'a-z')
      rescue ArgumentError => e
        raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME), cause: e
      end

      def validate_with_callback!(record_host)
        verdict = begin
          @srv_host_validator.call(record_host)
        rescue StandardError => e
          raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME), cause: e
        end

        unless verdict.equal?(true) || verdict.equal?(false)
          raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
        end
        return if verdict

        raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
      end

      def validate_hostname_labels!(record_host)
        valid = record_host.split('.', -1).all? do |label|
          /\A[a-z0-9_-]+\z/.match?(label)
        end
        return if valid

        raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
      end

      def validate_allowed_suffix!(record_host)
        return if record_host.end_with?(@srv_allowed_hosts_suffix)

        raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
      end

      # Ensures that a record's domain name matches that of the hostname.
      #
      # A hostname's domain name consists of each of the '.' delineated
      # parts after the first. For example, the hostname 'foo.bar.baz'
      # has the domain name 'bar.baz'.
      #
      # If the hostname has less than three parts, its domain name is the hostname itself.
      #
      # @param [ String ] record_host The host of the SRV record.
      #
      # @raise [ Mongo::Error::MismatchedDomain ] If the record's domain name doesn't match that of
      #   the hostname.
      def validate_same_origin!(record_host)
        srv_host_domain = @normalized_query_hostname.split('.')
        srv_is_less_than_three_parts = srv_host_domain.length < 3
        srv_host_domain = srv_host_domain[1..-1] unless srv_is_less_than_three_parts
        record_host_parts = record_host.split('.')

        if srv_is_less_than_three_parts && record_host_parts.length <= srv_host_domain.length
          raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
        end

        record_matches_domain = (record_host_parts.size > srv_host_domain.size) &&
                                (srv_host_domain == record_host_parts[-srv_host_domain.size..-1])
        return if record_matches_domain

        raise Error::MismatchedDomain.new(MISMATCHED_DOMAINNAME)
      end
    end
  end
end
