package patch

import (
	"encoding/json"
	"testing"
)

func TestFieldStates(t *testing.T) {
	type req struct {
		Limit Field[int] `json:"limit"`
	}
	cases := map[string]struct {
		body      string
		set, null bool
		value     int
	}{
		"absent": {`{}`, false, false, 0},
		"null":   {`{"limit":null}`, true, true, 0},
		"value":  {`{"limit":7}`, true, false, 7},
	}
	for name, tc := range cases {
		var r req
		if err := json.Unmarshal([]byte(tc.body), &r); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if r.Limit.Set != tc.set || r.Limit.Null != tc.null || r.Limit.Value != tc.value {
			t.Errorf("%s: got %+v", name, r.Limit)
		}
	}
	var r req
	if err := json.Unmarshal([]byte(`{"limit":"x"}`), &r); err == nil {
		t.Error("expected type error")
	}
}
