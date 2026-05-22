// Sequential (non-distributed) MapReduce. Useful for debugging map/reduce functions.

package main

import (
	"fmt"
	"io"
	"os"
	"plugin"
	"sort"

	"raft-mapreduce-kvstore/src/mr"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: mrsequential xxx.so inputfiles...\n")
		os.Exit(1)
	}

	mapf, reducef := loadPlugin(os.Args[1])

	var intermediate []mr.KeyValue
	for _, filename := range os.Args[2:] {
		file, err := os.Open(filename)
		if err != nil {
			fmt.Fprintf(os.Stderr, "cannot open %v\n", filename)
			os.Exit(1)
		}
		content, err := io.ReadAll(file)
		file.Close()
		if err != nil {
			fmt.Fprintf(os.Stderr, "cannot read %v\n", filename)
			os.Exit(1)
		}
		kva := mapf(filename, string(content))
		intermediate = append(intermediate, kva...)
	}

	sort.Sort(mr.ByKey(intermediate))

	ofile, _ := os.Create("mr-out-0")

	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)
		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
		i = j
	}
	ofile.Close()
}

func loadPlugin(filename string) (func(string, string) []mr.KeyValue, func(string, []string) string) {
	p, err := plugin.Open(filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot load plugin %v\n", filename)
		os.Exit(1)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot find Map in %v\n", filename)
		os.Exit(1)
	}
	mapf := xmapf.(func(string, string) []mr.KeyValue)
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot find Reduce in %v\n", filename)
		os.Exit(1)
	}
	reducef := xreducef.(func(string, []string) string)
	return mapf, reducef
}
