package osc

import (
	"encoding/xml"
	"fmt"
	"strings"
)

// Change is one primitive create/modify/delete within a replication diff.
type Change struct {
	Action   string // create, modify, delete
	Type     string // node, way, relation
	ID       string
	Version  string
	RawXML   string
	Tags     map[string]string
}

type osmChange struct {
	Create   actionBlock `xml:"create"`
	Modify   actionBlock `xml:"modify"`
	Delete   actionBlock `xml:"delete"`
}

type actionBlock struct {
	Nodes     []primitiveEl `xml:"node"`
	Ways      []primitiveEl `xml:"way"`
	Relations []primitiveEl `xml:"relation"`
}

type primitiveEl struct {
	XMLName xml.Name `xml:""`
	ID      string   `xml:"id,attr"`
	Version string   `xml:"version,attr"`
	Tags    []tagEl  `xml:"tag"`
	Inner   string   `xml:",innerxml"`
}

type tagEl struct {
	K string `xml:"k,attr"`
	V string `xml:"v,attr"`
}

// ParseOSC extracts primitive changes from decompressed OSC XML.
func ParseOSC(xmlBytes []byte) ([]Change, error) {
	var doc osmChange
	if err := xml.Unmarshal(xmlBytes, &doc); err != nil {
		return nil, fmt.Errorf("osc xml: %w", err)
	}
	var out []Change
	out = append(out, blockToChanges("create", doc.Create)...)
	out = append(out, blockToChanges("modify", doc.Modify)...)
	out = append(out, blockToChanges("delete", doc.Delete)...)
	return out, nil
}

func blockToChanges(action string, b actionBlock) []Change {
	var out []Change
	appendPrim := func(typ string, els []primitiveEl) {
		for _, el := range els {
			if el.ID == "" {
				continue
			}
			ver := el.Version
			if ver == "" {
				ver = "0"
			}
			tags := make(map[string]string, len(el.Tags))
			for _, t := range el.Tags {
				tags[t.K] = t.V
			}
			raw := strings.TrimSpace(el.Inner)
			if raw == "" {
				raw = fmt.Sprintf(`<%s id="%s" version="%s"/>`, typ, el.ID, ver)
			}
			out = append(out, Change{
				Action:  action,
				Type:    typ,
				ID:      el.ID,
				Version: ver,
				RawXML:  raw,
				Tags:    tags,
			})
		}
	}
	appendPrim("node", b.Nodes)
	appendPrim("way", b.Ways)
	appendPrim("relation", b.Relations)
	return out
}