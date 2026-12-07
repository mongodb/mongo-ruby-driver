# frozen_string_literal: true

# Copyright (C) 2026 MongoDB Inc.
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
    # Minimal IDNA label conversion used to normalize SRV names to A-labels.
    #
    # This implements the Punycode encoding and decoding algorithm from RFC 3492
    # and a conservative profile for non-ASCII labels. It does not enforce ASCII
    # hostname syntax; SRV validation applies the appropriate label rules after
    # normalization.
    module IDNA
      BASE = 36
      TMIN = 1
      TMAX = 26
      SKEW = 38
      DAMP = 700
      INITIAL_BIAS = 72
      INITIAL_N = 128
      MAX_CODEPOINT = 0x10ffff
      RTL_SCRIPTS = Regexp.union(
        /\p{Arabic}/u,
        /\p{Hebrew}/u,
        /\p{Syriac}/u,
        /\p{Thaana}/u,
        /\p{Nko}/u,
        /\p{Samaritan}/u,
        /\p{Mandaic}/u,
        /\p{Cypriot}/u,
        /\p{Lydian}/u,
        /\p{Meroitic_Hieroglyphs}/u,
        /\p{Meroitic_Cursive}/u,
        /\p{Kharoshthi}/u,
        /\p{Manichaean}/u,
        /\p{Avestan}/u,
        /\p{Inscriptional_Parthian}/u,
        /\p{Inscriptional_Pahlavi}/u,
        /\p{Psalter_Pahlavi}/u,
        /\p{Old_Turkic}/u,
        /\p{Adlam}/u,
        /\p{Hanifi_Rohingya}/u,
        /\p{Old_Hungarian}/u,
        /\p{Imperial_Aramaic}/u,
        /\p{Phoenician}/u,
        /\p{Ugaritic}/u,
        /\p{Mende_Kikakui}/u,
        /\p{Old_South_Arabian}/u,
        /\p{Old_North_Arabian}/u,
        /\p{Nabataean}/u,
        /\p{Palmyrene}/u,
        /\p{Hatran}/u
      )
      BIDI_DIGITS = /\A[0-9\u0660-\u0669\u06f0-\u06f9]\z/u
      # Potential RTL blocks from Unicode bidi data. These ranges supplement
      # Ruby's Unicode script properties; the label profile still rejects
      # codepoints unassigned by the current runtime's Unicode tables.
      RTL_CODEPOINT_RANGES = [
        0x0590..0x08ff,
        0xfb1d..0xfeff,
        0x10800..0x10cff,
        0x10d00..0x10eff,
        0x10f00..0x10fff,
        0x1e800..0x1e8df,
        0x1e900..0x1e95f,
        0x1ee00..0x1eeff,
      ].freeze

      extend self

      def to_ascii(domain)
        utf8 = domain.encode(Encoding::UTF_8).tr("\u3002\uFF0E\uFF61", '...')
        utf8.split('.', -1).map { |label| to_ascii_label(label) }.join('.')
      rescue EncodingError, ArgumentError, RangeError => e
        raise ArgumentError, 'Invalid IDNA hostname', cause: e
      end

      def to_ascii_label(label)
        return '' if label.empty?

        normalized = normalize_unicode_label(label)
        return normalize_ascii_label(normalized.tr('A-Z', 'a-z')) if normalized.ascii_only?

        "xn--#{encode(normalized.codepoints)}"
      end

      def normalize_unicode_label(label)
        normalized = label.unicode_normalize(:nfkc).downcase.unicode_normalize(:nfkc)
        return normalized if normalized.ascii_only?

        # Use a conservative IDNA profile for non-ASCII labels. Unicode
        # properties follow the Ruby runtime's Unicode version, so codepoints
        # unassigned by that runtime are rejected. ASCII labels are checked
        # separately because srvAllowedHostsSuffix has no extra syntax
        # validation and srvHostValidator may replace host label validation.
        valid = /\A[\p{L}\p{M}\p{N}-]+\z/u.match?(normalized)
        starts_with_mark = /\A\p{M}/u.match?(normalized)
        codepoints = normalized.codepoints
        invalid_hyphen_positions = normalized.start_with?('-') || normalized.end_with?('-')
        invalid_hyphen_positions ||= codepoints[2, 2] == [ 0x2d, 0x2d ]
        unless valid && !starts_with_mark && !invalid_hyphen_positions
          raise ArgumentError, 'Disallowed IDNA codepoint or hyphen position'
        end

        validate_bidi_label!(normalized)

        normalized
      end

      def validate_bidi_label!(label)
        characters = label.chars
        return unless characters.any? { |character| rtl_script_character?(character) }
        unless rtl_letter?(characters.first)
          raise ArgumentError, 'Invalid IDNA bidirectional label'
        end

        allowed = characters.all? do |character|
          rtl_letter?(character) || /\A\p{M}\z/u.match?(character) || character == '-' ||
            BIDI_DIGITS.match?(character)
        end
        raise ArgumentError, 'Invalid IDNA bidirectional label' unless allowed

        last_non_mark = characters.reverse.find { |character| !/\A\p{M}\z/u.match?(character) }
        unless rtl_letter?(last_non_mark) || BIDI_DIGITS.match?(last_non_mark)
          raise ArgumentError, 'Invalid IDNA bidirectional label'
        end

        has_arabic_indic = characters.any? { |character| character.ord.between?(0x0660, 0x0669) }
        has_european = characters.any? do |character|
          BIDI_DIGITS.match?(character) && !character.ord.between?(0x0660, 0x0669)
        end
        raise ArgumentError, 'Invalid IDNA bidirectional label' if has_arabic_indic && has_european
      end

      def rtl_letter?(character)
        character && rtl_script_character?(character) && /\A\p{L}\z/u.match?(character)
      end

      def rtl_script_character?(character)
        RTL_SCRIPTS.match?(character) || RTL_CODEPOINT_RANGES.any? { |range| range.cover?(character.ord) }
      end

      def normalize_ascii_label(label)
        return label unless label.start_with?('xn--')

        decoded = decode(label.delete_prefix('xn--'))
        raise ArgumentError, 'Invalid A-label' unless decoded.any? { |codepoint| codepoint >= 0x80 }

        normalized = normalize_unicode_label(decoded.pack('U*'))
        raise ArgumentError, 'Invalid A-label' if normalized.ascii_only?

        canonical = "xn--#{encode(normalized.codepoints)}"
        raise ArgumentError, 'Invalid A-label' unless canonical == label

        canonical
      end

      def encode(input)
        validate_codepoints!(input)

        output = +''
        basic_count = 0
        input.each do |codepoint|
          next unless codepoint < 0x80

          output << codepoint.chr(Encoding::US_ASCII)
          basic_count += 1
        end

        handled = basic_count
        output << '-' if basic_count.positive? && handled < input.length
        n = INITIAL_N
        delta = 0
        bias = INITIAL_BIAS

        while handled < input.length
          next_codepoint = input.select { |codepoint| codepoint >= n }.min
          raise ArgumentError, 'Invalid Punycode input' unless next_codepoint

          delta += (next_codepoint - n) * (handled + 1)
          n = next_codepoint

          input.each do |codepoint|
            if codepoint < n
              delta += 1
            elsif codepoint == n
              q = delta
              k = BASE
              loop do
                threshold = threshold(k, bias)
                break if q < threshold

                output << encode_digit(threshold + ((q - threshold) % (BASE - threshold)))
                q = (q - threshold) / (BASE - threshold)
                k += BASE
              end
              output << encode_digit(q)
              bias = adapt(delta, handled + 1, handled == basic_count)
              delta = 0
              handled += 1
            end
          end

          delta += 1
          n += 1
        end

        output
      end

      def decode(input)
        raise ArgumentError, 'Empty Punycode label' if input.empty?

        output = []
        delimiter = input.rindex('-')
        index = 0
        if delimiter
          input[0...delimiter].each_byte do |byte|
            raise ArgumentError, 'Invalid Punycode basic codepoint' unless byte < 0x80

            output << byte
          end
          index = delimiter + 1
        end

        n = INITIAL_N
        i = 0
        bias = INITIAL_BIAS

        while index < input.length
          old_i = i
          weight = 1
          k = BASE
          loop do
            raise ArgumentError, 'Truncated Punycode label' if index >= input.length

            digit = decode_digit(input.getbyte(index))
            index += 1
            i += digit * weight
            threshold = threshold(k, bias)
            break if digit < threshold

            weight *= BASE - threshold
            k += BASE
          end

          output_length = output.length + 1
          bias = adapt(i - old_i, output_length, old_i.zero?)
          n += i / output_length
          i %= output_length
          validate_codepoints!([ n ])
          output.insert(i, n)
          i += 1
        end

        output
      end

      def encode_digit(digit)
        raise ArgumentError, 'Invalid Punycode digit' unless digit.between?(0, BASE - 1)

        value = if digit < 26
                  digit + 97
                else
                  digit - 26 + 48
                end
        value.chr(Encoding::US_ASCII)
      end

      def decode_digit(byte)
        case byte
        when 48..57 then byte - 22
        when 65..90 then byte - 65
        when 97..122 then byte - 97
        else raise ArgumentError, 'Invalid Punycode digit'
        end
      end

      def threshold(k, bias)
        return TMIN if k <= bias + TMIN
        return TMAX if k >= bias + TMAX

        k - bias
      end

      def adapt(delta, num_points, first_time)
        delta = first_time ? delta / DAMP : delta / 2
        delta += delta / num_points
        k = 0
        while delta > ((BASE - TMIN) * TMAX) / 2
          delta /= BASE - TMIN
          k += BASE
        end
        k + (((BASE - TMIN + 1) * delta) / (delta + SKEW))
      end

      def validate_codepoints!(codepoints)
        invalid = codepoints.any? do |codepoint|
          codepoint.negative? || codepoint > MAX_CODEPOINT || codepoint.between?(0xd800, 0xdfff)
        end
        raise ArgumentError, 'Invalid Unicode codepoint' if invalid
      end
    end
  end
end
