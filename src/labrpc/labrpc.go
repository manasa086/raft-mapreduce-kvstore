// Simulated RPC layer for 6.824 labs.
// Supports unreliable networks, long delays, and reordering to stress-test Raft.

package labrpc

import (
	"bytes"
	"encoding/gob"
	"log"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type reqMsg struct {
	endname  interface{}
	svcMeth  string
	argsType reflect.Type
	args     []byte
	replyCh  chan replyMsg
}

type replyMsg struct {
	ok    bool
	reply []byte
}

// ClientEnd is one end of a simulated connection. Created by Network.MakeEnd.
type ClientEnd struct {
	endname interface{}
	ch      chan reqMsg
	done    chan struct{}
}

// Call sends an RPC, waits for a reply. Returns true if a reply arrived.
// False means the server didn't respond (e.g., crashed or network dropped it).
func (e *ClientEnd) Call(svcMeth string, args interface{}, reply interface{}) bool {
	req := reqMsg{}
	req.endname = e.endname
	req.svcMeth = svcMeth
	req.argsType = reflect.TypeOf(args)
	req.replyCh = make(chan replyMsg)

	qb := new(bytes.Buffer)
	qe := gob.NewEncoder(qb)
	if err := qe.EncodeValue(reflect.ValueOf(args)); err != nil {
		panic(err)
	}
	req.args = qb.Bytes()

	select {
	case e.ch <- req:
	case <-e.done:
		return false
	}

	rep := <-req.replyCh
	if rep.ok {
		rb := bytes.NewBuffer(rep.reply)
		rd := gob.NewDecoder(rb)
		if err := rd.Decode(reply); err != nil {
			log.Fatalf("ClientEnd.Call(): decode reply: %v\n", err)
		}
		return true
	}
	return false
}

// Network simulates an unreliable network connecting ClientEnds to Servers.
type Network struct {
	mu             sync.Mutex
	reliable       bool
	longDelays     bool
	longReordering bool
	ends           map[interface{}]*ClientEnd
	enabled        map[interface{}]bool
	servers        map[interface{}]*Server
	connections    map[interface{}]interface{}
	endCh          chan reqMsg
	done           chan struct{}
	count          int32
	bytes          int64
}

func MakeNetwork() *Network {
	rn := &Network{}
	rn.reliable = true
	rn.ends = make(map[interface{}]*ClientEnd)
	rn.enabled = make(map[interface{}]bool)
	rn.servers = make(map[interface{}]*Server)
	rn.connections = make(map[interface{}]interface{})
	rn.endCh = make(chan reqMsg, 1000)
	rn.done = make(chan struct{})

	go rn.processReqs()
	return rn
}

func (rn *Network) Cleanup() {
	close(rn.done)
}

func (rn *Network) Reliable(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.reliable = yes
}

func (rn *Network) LongReordering(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.longReordering = yes
}

func (rn *Network) LongDelays(yes bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.longDelays = yes
}

func (rn *Network) readEndInfo(endname interface{}) (enabled bool, servername interface{}, server *Server, reliable bool, longreordering bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	enabled = rn.enabled[endname]
	servername = rn.connections[endname]
	if servername != nil {
		server = rn.servers[servername]
	}
	reliable = rn.reliable
	longreordering = rn.longReordering
	return
}

func (rn *Network) isServerDead(endname interface{}, servername interface{}, server *Server) bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return !rn.enabled[endname] || rn.servers[servername] != server
}

func (rn *Network) processReqs() {
	for {
		select {
		case req := <-rn.endCh:
			atomic.AddInt32(&rn.count, 1)
			atomic.AddInt64(&rn.bytes, int64(len(req.args)))
			go rn.processReq(req)
		case <-rn.done:
			return
		}
	}
}

func (rn *Network) processReq(req reqMsg) {
	enabled, servername, server, reliable, longreordering := rn.readEndInfo(req.endname)

	if enabled && servername != nil && server != nil {
		if !reliable {
			ms := rand.Int() % 27
			time.Sleep(time.Duration(ms) * time.Millisecond)
		}

		if !reliable && (rand.Int()%1000) < 100 {
			req.replyCh <- replyMsg{false, nil}
			return
		}

		ech := make(chan replyMsg)
		go func() {
			r := server.dispatch(req)
			ech <- r
		}()

		var reply replyMsg
		replyTimeout := false
		if reliable {
			reply = <-ech
		} else {
			select {
			case reply = <-ech:
			case <-time.After(time.Duration(rand.Int()%900+100) * time.Millisecond):
				replyTimeout = true
			}
		}

		if replyTimeout || rn.isServerDead(req.endname, servername, server) {
			go func() { <-ech }()
			req.replyCh <- replyMsg{false, nil}
			return
		}

		if !reliable && (rand.Int()%1000) < 100 {
			req.replyCh <- replyMsg{false, nil}
			return
		}

		if longreordering && rand.Intn(900) < 600 {
			ms := 200 + rand.Intn(1+rand.Intn(2000))
			time.AfterFunc(time.Duration(ms)*time.Millisecond, func() {
				atomic.AddInt64(&rn.bytes, int64(len(reply.reply)))
				req.replyCh <- reply
			})
		} else {
			atomic.AddInt64(&rn.bytes, int64(len(reply.reply)))
			req.replyCh <- reply
		}
	} else {
		ms := 0
		if rn.longDelays {
			ms = rand.Int() % 7000
		} else {
			ms = rand.Int() % 100
		}
		time.AfterFunc(time.Duration(ms)*time.Millisecond, func() {
			req.replyCh <- replyMsg{false, nil}
		})
	}
}

func (rn *Network) MakeEnd(endname interface{}) *ClientEnd {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if _, ok := rn.ends[endname]; ok {
		log.Fatalf("MakeEnd: %v already exists\n", endname)
	}

	e := &ClientEnd{
		endname: endname,
		ch:      rn.endCh,
		done:    rn.done,
	}
	rn.ends[endname] = e
	rn.enabled[endname] = false
	rn.connections[endname] = nil

	return e
}

func (rn *Network) AddServer(servername interface{}, rs *Server) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.servers[servername] = rs
}

func (rn *Network) DeleteServer(servername interface{}) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.servers[servername] = nil
}

func (rn *Network) Connect(endname interface{}, servername interface{}) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.connections[endname] = servername
}

func (rn *Network) Enable(endname interface{}, enabled bool) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	rn.enabled[endname] = enabled
}

func (rn *Network) GetCount(servername interface{}) int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	svr := rn.servers[servername]
	return svr.GetCount()
}

func (rn *Network) GetTotalCount() int {
	return int(atomic.LoadInt32(&rn.count))
}

func (rn *Network) GetTotalBytes() int64 {
	return atomic.LoadInt64(&rn.bytes)
}

// Server hosts one or more Services, dispatching incoming RPCs.
type Server struct {
	mu       sync.Mutex
	services map[string]*Service
	count    int
}

func MakeServer() *Server {
	return &Server{services: make(map[string]*Service)}
}

func (rs *Server) AddService(svc *Service) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.services[svc.name] = svc
}

func (rs *Server) dispatch(req reqMsg) replyMsg {
	rs.mu.Lock()
	rs.count++
	dot := strings.LastIndex(req.svcMeth, ".")
	svcname := req.svcMeth[:dot]
	methname := req.svcMeth[dot+1:]
	svc, ok := rs.services[svcname]
	rs.mu.Unlock()

	if ok {
		return svc.dispatch(methname, req)
	}
	choices := []string{}
	for k := range rs.services {
		choices = append(choices, k)
	}
	log.Fatalf("labrpc.Server.dispatch(): unknown service %v; have %v\n", svcname, choices)
	return replyMsg{false, nil}
}

func (rs *Server) GetCount() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.count
}

// Service wraps a Go struct and exposes its exported methods as RPC handlers.
type Service struct {
	name    string
	rcvr    reflect.Value
	typ     reflect.Type
	methods map[string]reflect.Method
}

func MakeService(rcvr interface{}) *Service {
	svc := &Service{}
	svc.typ = reflect.TypeOf(rcvr)
	svc.rcvr = reflect.ValueOf(rcvr)
	svc.name = reflect.Indirect(svc.rcvr).Type().Name()
	svc.methods = make(map[string]reflect.Method)

	for m := 0; m < svc.typ.NumMethod(); m++ {
		method := svc.typ.Method(m)
		mtype := method.Type
		if method.PkgPath != "" {
			continue
		}
		// Must be: func (rcvr T) Method(args ArgT, reply *ReplyT)
		if mtype.NumIn() != 3 || mtype.In(2).Kind() != reflect.Ptr || mtype.NumOut() != 0 {
			continue
		}
		svc.methods[method.Name] = method
	}
	return svc
}

func (svc *Service) dispatch(methname string, req reqMsg) replyMsg {
	method, ok := svc.methods[methname]
	if !ok {
		choices := []string{}
		for k := range svc.methods {
			choices = append(choices, k)
		}
		log.Fatalf("labrpc.Service.dispatch(): unknown method %v; have %v\n", methname, choices)
		return replyMsg{false, nil}
	}

	// Decode args. argsType may be a pointer type.
	argsType := req.argsType
	isPtr := argsType.Kind() == reflect.Ptr
	if isPtr {
		argsType = argsType.Elem()
	}
	argsv := reflect.New(argsType)
	ab := bytes.NewBuffer(req.args)
	ad := gob.NewDecoder(ab)
	if err := ad.Decode(argsv.Interface()); err != nil {
		log.Fatalf("labrpc: decode args error: %v\n", err)
	}

	// The method expects either T or *T as the first arg.
	var callArgs reflect.Value
	if isPtr {
		callArgs = argsv // *T
	} else {
		callArgs = argsv.Elem() // T
	}

	// Allocate reply.
	replyType := method.Type.In(2).Elem()
	replyv := reflect.New(replyType)

	method.Func.Call([]reflect.Value{svc.rcvr, callArgs, replyv})

	rb := new(bytes.Buffer)
	re := gob.NewEncoder(rb)
	if err := re.EncodeValue(replyv); err != nil {
		log.Fatalf("labrpc: encode reply error: %v\n", err)
	}
	return replyMsg{true, rb.Bytes()}
}
