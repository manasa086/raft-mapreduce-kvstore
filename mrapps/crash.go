package main

import (
	"math/rand"
	"os"
	"strings"
	"time"
	"unicode"

	"raft-mapreduce-kvstore/src/mr"
)

// Map is identical to wc but randomly crashes to test coordinator fault tolerance.
func Map(filename string, contents string) []mr.KeyValue {
	maybeCrash()

	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := make([]mr.KeyValue, 0, len(words))
	for _, w := range words {
		kva = append(kva, mr.KeyValue{Key: w, Value: "1"})
	}
	return kva
}

// Reduce randomly crashes to stress-test coordinator reassignment.
func Reduce(key string, values []string) string {
	maybeCrash()
	return ""
}

func maybeCrash() {
	rr := rand.Intn(1000)
	if rr < 330 {
		os.Exit(1)
	} else if rr < 660 {
		time.Sleep(time.Duration(rand.Intn(1000)) * time.Millisecond)
	}
}
