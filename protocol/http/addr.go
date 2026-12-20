package http

import (
	"net/http"
	"strings"

	M "github.com/sagernet/sing/common/metadata"
)

func SourceAddress(request *http.Request) M.Socksaddr {
	address := M.ParseSocksaddr(request.RemoteAddr)
	var found bool
	for _, forwardFrom := range request.Header.Values("X-Forwarded-For") {
		for from := range strings.SplitSeq(forwardFrom, ",") {
			// Forwarded lists commonly put optional whitespace after the comma and
			// may begin with an unparsable token such as "unknown".
			originAddr := M.ParseAddr(strings.TrimSpace(from))
			if originAddr.IsValid() {
				address.Addr = originAddr
				found = true
				break
			}
		}
		if found {
			// Keep the first valid address across all field instances.
			break
		}
	}
	return address.Unwrap()
}
