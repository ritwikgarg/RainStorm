package utils

import (
	"fmt"
	"math"
	"regexp"
)

// PrintAsciiRingWithLegend prints a ring layout and legend mapping
// nodes (short form) to their actual IDs / hostnames.
func PrintAsciiRingWithLegend(nodes []string, ringNodesIDs []string) {
	n := len(nodes)
	if n == 0 {
		fmt.Println("(no nodes)")
		return
	}

	size := 15
	radius := float64(size) / 2
	center := size / 2

	// create empty grid
	grid := make([][]rune, size)
	for i := range grid {
		grid[i] = make([]rune, size)
		for j := range grid[i] {
			grid[i][j] = ' '
		}
	}

	// helper: extract last two digits from hostname like "fa25-cs425-3306@cs.illinois.edu"
	shortName := func(full string) string {
		re := regexp.MustCompile(`(\d{2})(?:@|$)`)
		m := re.FindStringSubmatch(full)
		if len(m) > 1 {
			return m[1]
		}
		// fallback: last 2 chars if pattern not found
		if len(full) >= 2 {
			return full[len(full)-2:]
		}
		return full
	}

	// node positions around the circle
	type point struct{ x, y int }
	positions := make([]point, n)
	for i := 0; i < n; i++ {
		theta := 2 * math.Pi * float64(i) / float64(n)
		x := int(math.Round(radius*math.Cos(theta))) + center
		y := int(math.Round(radius*math.Sin(theta))) + center
		positions[i] = point{x, y}
	}

	// draw connecting lines between nodes (rough circle)
	for i := 0; i < n; i++ {
		a := positions[i]
		b := positions[(i+1)%n]
		drawLine(grid, a.x, a.y, b.x, b.y, '-')
	}

	// draw node short labels (like "06", "09", etc.)
	for i, p := range positions {
		label := []rune(shortName(nodes[i]))
		for k, r := range label {
			if p.y >= 0 && p.y < size && p.x+k >= 0 && p.x+k < size {
				grid[p.y][p.x+k] = r
			}
		}
	}

	// print ring
	for _, row := range grid {
		fmt.Println(string(row))
	}
	fmt.Println()

	// legend
	fmt.Println("Legend:")
	for i, node := range nodes {
		fmt.Printf("  %s → %s → %s\n", shortName(node), node, ringNodesIDs[i])
	}
	fmt.Println()
}

// drawLine connects two grid points roughly with char c.
func drawLine(grid [][]rune, x1, y1, x2, y2 int, c rune) {
	dx := abs(x2 - x1)
	dy := abs(y2 - y1)
	sx := -1
	if x1 < x2 {
		sx = 1
	}
	sy := -1
	if y1 < y2 {
		sy = 1
	}
	err := dx - dy

	for {
		if y1 >= 0 && y1 < len(grid) && x1 >= 0 && x1 < len(grid[y1]) {
			grid[y1][x1] = c
		}
		if x1 == x2 && y1 == y2 {
			break
		}
		e2 := 2 * err
		if e2 > -dy {
			err -= dy
			x1 += sx
		}
		if e2 < dx {
			err += dx
			y1 += sy
		}
	}
}

func abs(a int) int {
	if a < 0 {
		return -a
	}
	return a
}
