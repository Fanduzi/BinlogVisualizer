package analyzer

import "strconv"

type fusedGroupSelection struct {
	selector *GTIDSelector
	thread   bool
	matched  bool
	retained bool
	// A GTID can precede the QUERY that supplies the thread id. The exact
	// reader holds it until then, but rejects attribution after other events.
	held, unattributed bool
	heldTS             uint32
	heldServer         serverProvenance
	mariaDomain        uint32
	mariaServer        uint32
	mariaSeq           uint64
	mariaSource        string
}

// ObserveGTIDFlavor resolves the file's flavor even for out-of-window groups.
func (f *FastChunk) ObserveGTIDFlavor(flavor string) {
	if selector := f.group.selector; selector != nil {
		if selector.Flavor() != flavor {
			f.replay = true
		}
		f.a.inputGTIDFlavor = flavor
	}
}

// OnMariaDBGTID opens a MariaDB group. Even out-of-window identities can
// affect the matched set when a domain's sequence numbers repeat.
func (f *FastChunk) OnMariaDBGTID(ts uint32, start, end, size int64, domain, server uint32, seq uint64, inside bool) {
	g := f.group
	if !inside {
		if g.selector != nil && f.a.matchedGTIDs.readMariaDB(uint64(domain), uint64(server), seq, false) != nil {
			f.replay = true
		}
		return
	}
	f.startGTID(ts, start, end, size, 0, 0)
	f.maria, f.mariaFile = true, true
	if g.mariaSource == "" || domain != g.mariaDomain || server != g.mariaServer {
		g.mariaSource = strconv.FormatUint(uint64(domain), 10) + "-" + strconv.FormatUint(uint64(server), 10)
		g.mariaDomain, g.mariaServer = domain, server
	}
	g.mariaSeq = seq
	g.matched = g.selector.matchMariaDB(g.mariaSource, seq)
	f.retainOpeningGTID(ts)
	if g.matched {
		f.cur.sid, f.cur.gno = f.internSID(g.mariaSource), int64(seq)
	}
}

// KeepRowKeys allows a rejected group's rows to use the validating keyless scan.
func (f *FastChunk) KeepRowKeys() bool {
	if !f.cur.open || !f.group.matched {
		return false
	}
	if !f.group.thread {
		return true
	}
	_, keep := f.a.threadIDSet[f.cur.threadID]
	return f.cur.threadID != 0 && keep
}

func (f *FastChunk) retainOpeningGTID(ts uint32) {
	g := f.group
	if !g.matched {
		return
	}
	if g.thread {
		g.held, g.heldTS, g.heldServer = true, ts, f.server
		return
	}
	if f.retainGroupEvent(ts) {
		f.countEvent(ts)
	}
}

func (f *FastChunk) retainGroupEvent(ts uint32) bool {
	g := f.group
	if !f.cur.open || !g.matched {
		return false
	}
	if g.thread {
		if f.cur.threadID == 0 {
			g.unattributed = true
			return false
		}
		if g.unattributed {
			f.replay = true
			return false
		}
		if _, keep := f.a.threadIDSet[f.cur.threadID]; !keep {
			return false
		}
		if g.held {
			f.countEvent(g.heldTS)
			f.countGroupServer(g.heldServer)
			g.held = false
		}
	}
	f.countGroupServer(f.server)
	g.retained = true
	return true
}

func (f *FastChunk) countGroupServer(server serverProvenance) {
	if !f.workloadOnly {
		f.a.reportAgg.consumeProvenance(server.serverID, server.serverVersion, server.serverFlavor)
	}
}

func (f *FastChunk) finishGroup() {
	g := f.group
	if !f.cur.startBoundary && g.selector != nil {
		f.replay = true
	}
	if g.selector != nil {
		var err error
		if f.maria {
			err = f.a.matchedGTIDs.readMariaDB(uint64(g.mariaDomain), uint64(g.mariaServer), g.mariaSeq, g.retained)
		} else if g.retained && f.cur.sid != 0 {
			err = f.a.matchedGTIDs.addMySQL(f.sid(f.cur.sid), uint64(f.cur.gno))
		}
		if err != nil {
			f.replay = true
		}
	}
	g.held, g.unattributed, g.retained = false, false, false
	g.matched = g.selector == nil
}

func (f *FastChunk) mariaGTID(sid uint16, gno int64) string {
	return f.sid(sid) + "-" + strconv.FormatUint(uint64(gno), 10)
}
