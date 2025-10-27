package utils

import (
	"fmt"
	"math"
)

// printAsciiRingWithLegend prints a ring-shaped layout and a legend mapping
// node numbers to their actual IDs or hostnames.
func PrintAsciiRingWithLegend(nodes []string, ringNodesIDs []string) {
	n := len(nodes)
	if n == 0 {
		fmt.Println("(no nodes)")
		return
	}

	// grid parameters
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

	// draw node labels (numbers)
	for i, p := range positions {
		label := []rune(fmt.Sprintf("%d", i+1))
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
		fmt.Printf("  %d → %s → %s\n", i+1, node, ringNodesIDs[i])
	}
	fmt.Println()
}

// simple ASCII line drawing (Bresenham)
func drawLine(grid [][]rune, x0, y0, x1, y1 int, ch rune) {
	dx := int(math.Abs(float64(x1 - x0)))
	dy := int(math.Abs(float64(y1 - y0)))
	sx := -1
	if x0 < x1 {
		sx = 1
	}
	sy := -1
	if y0 < y1 {
		sy = 1
	}
	err := dx - dy

	for {
		if x0 >= 0 && x0 < len(grid) && y0 >= 0 && y0 < len(grid) && grid[y0][x0] == ' ' {
			grid[y0][x0] = ch
		}
		if x0 == x1 && y0 == y1 {
			break
		}
		e2 := 2 * err
		if e2 > -dy {
			err -= dy
			x0 += sx
		}
		if e2 < dx {
			err += dx
			y0 += sy
		}
	}
}
