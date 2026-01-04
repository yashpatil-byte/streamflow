# Contributing to StreamFlow

Thank you for your interest in contributing to StreamFlow! This document provides guidelines and instructions for contributing.

## Getting Started

### Prerequisites

- Go 1.21 or higher
- Git
- Make (optional, for convenience commands)

### Setup Development Environment

```bash
# Fork the repository on GitHub
# Clone your fork
git clone https://github.com/YOUR_USERNAME/streamflow.git
cd streamflow

# Add upstream remote
git remote add upstream https://github.com/ORIGINAL_OWNER/streamflow.git

# Install dependencies
go mod download

# Run tests to verify setup
go test ./tests/...
```

## Development Workflow

### 1. Create a Branch

```bash
git checkout -b feature/your-feature-name
```

Branch naming conventions:
- `feature/` - New features
- `fix/` - Bug fixes
- `docs/` - Documentation updates
- `perf/` - Performance improvements
- `test/` - Test additions/fixes

### 2. Make Changes

- Write clean, idiomatic Go code
- Follow existing code style
- Add tests for new functionality
- Update documentation as needed

### 3. Run Tests

```bash
# Run all tests
make test

# Run tests with coverage
make test-coverage

# Run benchmarks
make benchmark

# Format code
make fmt
```

### 4. Commit Changes

Write clear, descriptive commit messages:

```bash
git commit -m "Add session window merging logic

- Implement window merging based on gap threshold
- Add tests for edge cases (adjacent windows, large gaps)
- Update WindowAssigner interface documentation
"
```

Format: `<type>: <short summary> (50 chars max)`

Types: `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `chore`

### 5. Push and Create Pull Request

```bash
git push origin feature/your-feature-name
```

Then create a Pull Request on GitHub with:
- Clear description of changes
- Link to related issues
- Screenshots/examples if applicable

## Code Style Guidelines

### Go Style

Follow [Effective Go](https://golang.org/doc/effective_go.html) and:

```go
// ✅ Good
func NewMapOperator(name string, fn MapFunc) *MapOperator {
    return &MapOperator{
        name: name,
        fn:   fn,
    }
}

// ❌ Bad
func newMapOperator(Name string,fn MapFunc)*MapOperator{
    return &MapOperator{name:Name,fn:fn}
}
```

### Naming Conventions

- **Packages**: lowercase, no underscores (`operator`, not `stream_operator`)
- **Interfaces**: noun or adjective (`Source`, `Operator`, `Runnable`)
- **Exported names**: PascalCase (`NewStream`, `MapFunc`)
- **Private names**: camelCase (`processEvent`, `windowState`)

### Error Handling

```go
// ✅ Return errors, don't panic
func (s *Source) Start() error {
    file, err := os.Open(s.path)
    if err != nil {
        return fmt.Errorf("failed to open file: %w", err)
    }
    defer file.Close()
    // ...
}

// ❌ Don't panic for expected errors
func (s *Source) Start() {
    file := os.Open(s.path) // panics on error
    // ...
}
```

### Testing

```go
// Test naming: Test<Function>_<Scenario>_<ExpectedResult>
func TestTumblingWindow_EventAtBoundary_AssignedToNextWindow(t *testing.T) {
    assigner := NewTumblingWindowAssigner(60 * time.Second)
    windows := assigner.AssignWindows(60000) // Exactly at boundary
    
    if windows[0].Start != 60000 {
        t.Errorf("expected start=60000, got %d", windows[0].Start)
    }
}
```

## Areas for Contribution

### 🌟 High Priority

1. **Watermark Support**
   - Handle late events correctly
   - Implement watermark generators
   - Add allowed lateness configuration

2. **Multi-Stream Joins**
   - Inner join, outer join
   - Time-windowed joins
   - Buffering strategy

3. **Dynamic Scaling**
   - Add/remove workers at runtime
   - Rebalance partitions
   - State migration

### 🔧 Medium Priority

4. **Session Window Merging**
   - Merge adjacent sessions
   - Handle overlapping sessions
   - Optimize merging algorithm

5. **Better Error Handling**
   - Error channels
   - Retry policies
   - Dead letter queues

6. **HTTP Source/Sink**
   - REST API endpoints
   - Webhook support
   - Server-sent events

### 📚 Documentation

7. **More Examples**
   - IoT sensor aggregation
   - Log processing pipeline
   - Real-time fraud detection

8. **Tutorials**
   - Video walkthroughs
   - Blog posts
   - Conference talks

### 🧪 Testing

9. **Chaos Testing**
   - Process failures
   - Network partitions
   - Disk failures

10. **Performance Testing**
    - Large-scale benchmarks
    - Memory profiling
    - Latency analysis

## Pull Request Process

1. **Update Documentation**
   - README.md if adding features
   - ARCHITECTURE.md for design changes
   - Code comments for complex logic

2. **Add Tests**
   - Unit tests for new functions
   - Integration tests for new features
   - Benchmarks for performance changes

3. **Pass CI Checks**
   - All tests pass
   - Code is formatted (`go fmt`)
   - No linter warnings

4. **Request Review**
   - Tag relevant maintainers
   - Respond to feedback
   - Make requested changes

5. **Squash Commits** (if requested)
   ```bash
   git rebase -i HEAD~N
   git push --force-with-lease
   ```

## Code Review Guidelines

### As a Reviewer

- Be respectful and constructive
- Explain reasoning for suggestions
- Distinguish between "must fix" and "nice to have"
- Approve once satisfied

### As an Author

- Don't take feedback personally
- Ask questions if unclear
- Make changes promptly
- Thank reviewers for their time

## Release Process

(For maintainers)

1. Update version in `go.mod`
2. Update CHANGELOG.md
3. Tag release: `git tag -a v1.0.0 -m "Release v1.0.0"`
4. Push tag: `git push origin v1.0.0`
5. Create GitHub release with notes

## Questions?

- Open an issue for bugs or feature requests
- Start a discussion for design questions
- Reach out to maintainers directly for sensitive issues

## Code of Conduct

- Be respectful and inclusive
- Welcome newcomers
- Focus on the work, not the person
- Assume good intentions

## License

By contributing, you agree that your contributions will be licensed under the MIT License.

---

**Thank you for contributing to StreamFlow!** 🌊

