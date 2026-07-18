package risk

import (
	"errors"
	"math"
	"testing"
)

func TestDecimalStepAlignmentIsExact(t *testing.T) {
	cases := []struct {
		value string
		step  string
		ok    bool
	}{
		{value: "0.00003000", step: "0.00001000", ok: true},
		{value: "0.00003001", step: "0.00001000", ok: false},
		{value: "9007199254740993.00000000", step: "0.00000001", ok: true},
		{value: "123.456", step: "0", ok: true},
	}
	for _, tc := range cases {
		got, err := decimalAligned(tc.value, tc.step)
		if err != nil || got != tc.ok {
			t.Fatalf("decimalAligned(%q,%q)=(%v,%v), want %v", tc.value, tc.step, got, err, tc.ok)
		}
	}
}

func TestParseUnsignedDecimalRejectsNonPlainAndSignedValues(t *testing.T) {
	for _, value := range []string{"", "-0", "-1", "+1", "1e-8", "NaN", "Inf", ".1", "1.", "1/2", " 1"} {
		t.Run(value, func(t *testing.T) {
			if _, err := parseUnsignedDecimal(value); err == nil {
				t.Fatalf("parseUnsignedDecimal(%q) error=nil", value)
			}
		})
	}
	for _, value := range []string{"0", "0000", "1", "1.0", "000001.230000000000000000", "99999999999999999999.999999999999999999"} {
		t.Run("valid_"+value, func(t *testing.T) {
			if _, err := parseUnsignedDecimal(value); err != nil {
				t.Fatalf("parseUnsignedDecimal(%q): %v", value, err)
			}
		})
	}
}

func TestDecimalNumeric38Scale18Boundaries(t *testing.T) {
	tests := []struct {
		value string
		ok    bool
	}{
		{value: "99999999999999999999.999999999999999999", ok: true},
		{value: "000001.230000000000000000", ok: true},
		{value: "9007199254740993.00000000", ok: true},
		{value: "999999999999999999999", ok: false},
		{value: "123456789012345678901.1", ok: false},
		{value: "1.0000000000000000000", ok: false},
		{value: "0.1234567890123456789", ok: false},
	}
	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			err := validateNumeric38Scale18(tc.value)
			if (err == nil) != tc.ok {
				t.Fatalf("validateNumeric38Scale18(%q) error=%v, ok=%v", tc.value, err, tc.ok)
			}
		})
	}
}

func TestDecimalNumericEqualityIgnoresLexicalSpelling(t *testing.T) {
	for _, pair := range [][2]string{{"1", "1.0"}, {"1.000", "0001"}, {"0.000", "0"}} {
		equal, err := decimalsEqual(pair[0], pair[1])
		if err != nil || !equal {
			t.Fatalf("decimalsEqual(%q,%q)=(%v,%v)", pair[0], pair[1], equal, err)
		}
	}
	equal, err := decimalsEqual("1.0001", "1.0002")
	if err != nil || equal {
		t.Fatalf("decimalsEqual mismatch=(%v,%v)", equal, err)
	}
}

func TestNormalizeAuthoritativeDecimal(t *testing.T) {
	tests := []struct {
		name          string
		exact         string
		exactPresent  bool
		legacy        float64
		legacyPresent bool
		want          string
		wantDisplay   float64
		wantErr       error
	}{
		{name: "exact only", exact: "9007199254740993.00000000", exactPresent: true, want: "9007199254740993.00000000", wantDisplay: 9007199254740992},
		{name: "legacy only", legacy: 0.00000001, legacyPresent: true, want: "0.00000001", wantDisplay: 0.00000001},
		{name: "numeric spelling equivalent", exact: "1.000", exactPresent: true, legacy: 1, legacyPresent: true, want: "1.000", wantDisplay: 1},
		{name: "legacy matches derived display", exact: "9007199254740993", exactPresent: true, legacy: 9007199254740992, legacyPresent: true, want: "9007199254740993", wantDisplay: 9007199254740992},
		{name: "conflict", exact: "1.25", exactPresent: true, legacy: 1.5, legacyPresent: true, wantErr: ErrDecimalConflict},
		{name: "too many integer digits", exact: "999999999999999999999", exactPresent: true, wantErr: ErrDecimalOutOfRange},
		{name: "too much scale", exact: "0.1234567890123456789", exactPresent: true, wantErr: ErrDecimalOutOfRange},
		{name: "negative zero legacy", legacy: math.Copysign(0, -1), legacyPresent: true, wantErr: ErrDecimalOutOfRange},
		{name: "missing", wantErr: ErrDecimalOutOfRange},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, display, err := NormalizeAuthoritativeDecimal(tc.exact, tc.exactPresent, tc.legacy, tc.legacyPresent)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("error=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want || display != tc.wantDisplay {
				t.Fatalf("NormalizeAuthoritativeDecimal()=(%q,%v,%v), want (%q,%v,nil)", got, display, err, tc.want, tc.wantDisplay)
			}
		})
	}
}
