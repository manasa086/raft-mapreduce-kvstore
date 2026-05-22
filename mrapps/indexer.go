package main

import (
	"strings"
	"unicode"

	"raft-mapreduce-kvstore/src/mr"
)

// Map emits (word, filename) pairs.
func Map(filename string, contents string) []mr.KeyValue {
	ff := func(r rune) bool { return !unicode.IsLetter(r) }
	words := strings.FieldsFunc(contents, ff)
	kva := make([]mr.KeyValue, 0, len(words))
	for _, w := range words {
		kva = append(kva, mr.KeyValue{Key: w, Value: filename})
	}
	return kva
}

// Reduce collects unique filenames for each word.
func Reduce(key string, values []string) string {
	seen := make(map[string]bool)
	unique := []string{}
	for _, v := range values {
		if !seen[v] {
			seen[v] = true
			unique = append(unique, v)
		}
	}
	return strings.Join(unique, ",")
}
