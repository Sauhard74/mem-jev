package domain

type Trust string

const (
	TrustUnknown Trust = ""
	TrustClean   Trust = "clean"
	TrustTainted Trust = "tainted"
)

const TrustFieldName = "trust"

func ParseTrust(value string) (Trust, bool) {
	switch Trust(value) {
	case TrustClean, TrustTainted:
		return Trust(value), true
	default:
		return TrustUnknown, false
	}
}

func StoredTrust(value string) Trust {
	trust, ok := ParseTrust(value)
	if !ok {
		return TrustUnknown
	}
	return trust
}

func (t Trust) Creditable(requireTrust bool) bool {
	if t == TrustTainted {
		return false
	}
	return t == TrustClean || !requireTrust
}
