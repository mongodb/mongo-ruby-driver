# frozen_string_literal: true

require 'lite_spec_helper'

describe Mongo::Srv::IDNA do
  describe '.to_ascii' do
    it 'converts Unicode labels to A-labels' do
      expect(described_class.to_ascii('bücher.de')).to eq('xn--bcher-kva.de')
      expect(described_class.to_ascii('公司.CN')).to eq('xn--55qx5d.cn')
    end

    it 'normalizes existing A-labels to lowercase' do
      expect(described_class.to_ascii('XN--55QX5D.CN')).to eq('xn--55qx5d.cn')
    end

    it 'normalizes the alternate Unicode dot separators' do
      expect(described_class.to_ascii('公司。CN')).to eq('xn--55qx5d.cn')
    end

    it 'normalizes after lowercasing Unicode labels' do
      decomposed = "\u03AA\u0301.example.com"
      composed = "\u0390.example.com"
      a_label = described_class.to_ascii(decomposed)

      expect(a_label).to eq(described_class.to_ascii(composed))
      expect(described_class.to_ascii(a_label)).to eq(a_label)
    end

    it 'rejects malformed A-labels' do
      expect { described_class.to_ascii('xn--.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
    end

    it 'rejects Unicode symbols that are not valid IDNA labels' do
      expect { described_class.to_ascii('😀.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('xn--e28h.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
    end

    it 'rejects Unicode labels and A-labels with prohibited hyphen positions' do
      expect { described_class.to_ascii('-é.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('xn----bga.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('ab--é.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
    end

    it 'classifies Sidetic as RTL without relying on a runtime script property' do
      expect(described_class.rtl_script_character?("\u{10940}")).to be true
      expect { described_class.to_ascii("\u{10940}a.example.com") }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
    end

    it 'enforces the bidirectional rules for RTL labels and A-labels' do
      expect { described_class.to_ascii('اa.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('xn--a-ymc.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('𐬀a.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('xn--a-sn5i.example.com') }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii("\u{10E80}a.example.com") }
        .to raise_error(ArgumentError, /Invalid IDNA hostname/)
      expect { described_class.to_ascii('ا١.example.com') }.not_to raise_error
    end
  end

  describe '.encode and .decode' do
    it 'matches the RFC 3492 sample encoding and decodes it back' do
      label = '他们为什么不说中文'
      punycode = 'ihqwcrb4cv8a8dqg056pqjye'

      expect(described_class.encode(label.codepoints)).to eq(punycode)
      expect(described_class.decode(punycode)).to eq(label.codepoints)
    end

    it 'preserves basic code points in the RFC 3492 sample' do
      label = '3年B組金八先生'

      expect(described_class.encode(label.codepoints)).to eq('3B-ww4c5e180e575a65lsy2b')
    end
  end
end
