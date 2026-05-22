package main

import (
	"strconv"
	"strings"
	"unicode"

	"raft-mapreduce-kvstore/src/mr"
)

// Map emits one ("word", "1") pair per word in the document.
func Map(filename string, contents string) []mr.KeyValue {
	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := make([]mr.KeyValue, 0, len(words))
	for _, w := range words {
		kva = append(kva, mr.KeyValue{Key: w, Value: "1"})
	}
	return kva
}

// Reduce counts occurrences of the key by summing the "1" values.
func Reduce(key string, values []string) string {
	return strconv.Itoa(len(values))
}
