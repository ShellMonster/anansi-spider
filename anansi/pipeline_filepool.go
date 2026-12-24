package anansi

import (
	"bufio"
	"compress/gzip"
	"container/list"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type tablePartState struct {
	partIndex    int
	bytesWritten int64
	hasData      bool
}

type lruWriterEntry[W interface{ Close() error }] struct {
	stem   string
	writer W
	elem   *list.Element
}

// lruTableWriterPool manages per-table filename disambiguation, part rotation
// state, and an LRU-bounded pool of open file-backed writers shared by
// CSVPipeline and JSONLPipeline (SSOT). Callers hold their own mutex when
// invoking Locked methods.
type lruTableWriterPool[W interface{ Close() error }] struct {
	dir          string
	ext          string
	maxOpen      int
	maxFileBytes int64
	gzipEnabled  bool

	writers    map[string]*lruWriterEntry[W]
	lru        *list.List
	fileOwners map[string]string
	tableStems map[string]string
	parts      map[string]*tablePartState
}

func newLRUTableWriterPool[W interface{ Close() error }](dir, ext string, maxOpen int) lruTableWriterPool[W] {
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpenPipelineFiles
	}
	return lruTableWriterPool[W]{
		dir:        dir,
		ext:        ext,
		maxOpen:    maxOpen,
		writers:    make(map[string]*lruWriterEntry[W]),
		lru:        list.New(),
		fileOwners: make(map[string]string),
		tableStems: make(map[string]string),
		parts:      make(map[string]*tablePartState),
	}
}

func (p *lruTableWriterPool[W]) setMaxOpen(n int) {
	if n > 0 {
		p.maxOpen = n
	}
}

func (p *lruTableWriterPool[W]) setMaxFileBytes(n int64) {
	if n > 0 {
		p.maxFileBytes = n
	} else {
		p.maxFileBytes = 0
	}
}

func (p *lruTableWriterPool[W]) setGzip(enabled bool) {
	p.gzipEnabled = enabled
}

func (p *lruTableWriterPool[W]) resolveStemLocked(table string) string {
	raw := strings.TrimSpace(table)
	if stem, ok := p.tableStems[raw]; ok {
		return stem
	}
	safeName := sanitizeTableFileName(raw)
	if owner, exists := p.fileOwners[safeName]; !exists || owner == raw {
		p.fileOwners[safeName] = raw
		p.tableStems[raw] = safeName
		return safeName
	}
	stem := disambiguateTableFileName(raw, safeName)
	p.tableStems[raw] = stem
	return stem
}

func (p *lruTableWriterPool[W]) partStateLocked(fileStem string) *tablePartState {
	st, ok := p.parts[fileStem]
	if !ok {
		partIndex := 0
		if p.maxFileBytes > 0 && p.dir != "" && p.ext != "" {
			partIndex = discoverInitialPartIndex(p.dir, fileStem, p.ext, p.gzipEnabled, p.maxFileBytes)
		}
		st = &tablePartState{partIndex: partIndex}
		p.parts[fileStem] = st
	}
	return st
}

func (p *lruTableWriterPool[W]) getOrOpenLocked(
	table string,
	openFn func(fileStem string, state *tablePartState) (W, error),
) (string, W, error) {
	fileStem := p.resolveStemLocked(table)
	if ent, ok := p.writers[fileStem]; ok {
		p.lru.MoveToFront(ent.elem)
		return fileStem, ent.writer, nil
	}

	if err := p.evictIfNeededLocked(); err != nil {
		var zero W
		return "", zero, err
	}

	st := p.partStateLocked(fileStem)
	w, err := openFn(fileStem, st)
	if err != nil {
		var zero W
		return "", zero, err
	}
	ent := &lruWriterEntry[W]{
		stem:   fileStem,
		writer: w,
	}
	ent.elem = p.lru.PushFront(ent)
	p.writers[fileStem] = ent
	return fileStem, w, nil
}

func (p *lruTableWriterPool[W]) shouldRotateLocked(fileStem string, nextBytes int64) bool {
	if p.maxFileBytes <= 0 {
		return false
	}
	st := p.parts[fileStem]
	if st == nil || !st.hasData {
		return false
	}
	return st.bytesWritten+nextBytes > p.maxFileBytes
}

func (p *lruTableWriterPool[W]) rotateLocked(
	fileStem string,
	openFn func(fileStem string, state *tablePartState) (W, error),
) (W, error) {
	if ent, ok := p.writers[fileStem]; ok {
		p.lru.Remove(ent.elem)
		delete(p.writers, fileStem)
		if err := ent.writer.Close(); err != nil {
			var zero W
			return zero, err
		}
	}

	st := p.partStateLocked(fileStem)
	st.partIndex++
	for p.dir != "" && p.ext != "" {
		candidate := tablePartPath(p.dir, fileStem, p.ext, st.partIndex, p.gzipEnabled)
		info, err := os.Stat(candidate)
		if errors.Is(err, os.ErrNotExist) || (err == nil && info.Size() == 0) {
			break
		}
		if err != nil {
			break
		}
		st.partIndex++
	}
	st.bytesWritten = 0
	st.hasData = false

	if err := p.evictIfNeededLocked(); err != nil {
		var zero W
		return zero, err
	}

	w, err := openFn(fileStem, st)
	if err != nil {
		var zero W
		return zero, err
	}
	ent := &lruWriterEntry[W]{
		stem:   fileStem,
		writer: w,
	}
	ent.elem = p.lru.PushFront(ent)
	p.writers[fileStem] = ent
	return w, nil
}

func (p *lruTableWriterPool[W]) evictIfNeededLocked() error {
	maxOpen := p.maxOpen
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpenPipelineFiles
	}
	for len(p.writers) >= maxOpen {
		back := p.lru.Back()
		if back == nil {
			break
		}
		old := back.Value.(*lruWriterEntry[W])
		p.lru.Remove(back)
		delete(p.writers, old.stem)
		if err := old.writer.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (p *lruTableWriterPool[W]) closeAllLocked() error {
	var errs []error
	for k, ent := range p.writers {
		if err := ent.writer.Close(); err != nil {
			errs = append(errs, err)
		}
		delete(p.writers, k)
	}
	if p.lru != nil {
		p.lru.Init()
	}
	return errors.Join(errs...)
}

// tablePartPath constructs the canonical file path for a pipeline table part:
//   - part 0: <dir>/<stem>.<ext>[.gz]
//   - part N: <dir>/<stem>.NNN.<ext>[.gz] (N >= 1)
func tablePartPath(dir, fileStem, ext string, partIndex int, gzipEnabled bool) string {
	fullExt := ext
	if gzipEnabled {
		fullExt += ".gz"
	}
	if partIndex <= 0 {
		return filepath.Join(dir, fileStem+"."+fullExt)
	}
	return filepath.Join(dir, fmt.Sprintf("%s.%03d.%s", fileStem, partIndex, fullExt))
}

// discoverInitialPartIndex scans dir for pre-existing rotated parts matching
// <fileStem>.<ext>[.gz] or <fileStem>.<NNN>.<ext>[.gz]. If any part >= 1
// exists, or if the highest existing part is non-empty under gzip, or its size
// is >= maxFileBytes, it returns highestPart + 1 so reopened pipelines never
// append back into part 0 or corrupt/overfill pre-existing parts.
func discoverInitialPartIndex(dir, fileStem, ext string, gzipEnabled bool, maxFileBytes int64) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	suffix := "." + ext
	if gzipEnabled {
		suffix += ".gz"
	}

	highestPart := -1
	var highestSize int64
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		idx, ok := parseTablePartIndex(ent.Name(), fileStem, suffix)
		if !ok || idx <= highestPart {
			continue
		}
		highestPart = idx
		if info, statErr := os.Stat(filepath.Join(dir, ent.Name())); statErr == nil {
			highestSize = info.Size()
		} else {
			highestSize = 0
		}
	}
	if highestPart < 0 {
		return 0
	}
	if highestPart >= 1 || (highestSize > 0 && gzipEnabled) || highestSize >= maxFileBytes {
		return highestPart + 1
	}
	return 0
}

func parseTablePartIndex(name, fileStem, suffix string) (int, bool) {
	if name == fileStem+suffix {
		return 0, true
	}
	prefix := fileStem + "."
	if len(name) <= len(prefix)+len(suffix) || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	mid := name[len(prefix) : len(name)-len(suffix)]
	if len(mid) < 3 {
		return 0, false
	}
	idx, err := strconv.Atoi(mid)
	if err != nil || idx < 1 || fmt.Sprintf("%03d", idx) != mid {
		return 0, false
	}
	return idx, true
}

// rotatingFileSink wraps an appendable file with buffered I/O, optional gzip
// compression, and logical byte accounting shared across CSVPipeline and
// JSONLPipeline (SSOT).
type rotatingFileSink struct {
	path        string
	file        *os.File
	bw          *bufio.Writer
	gz          *gzip.Writer
	state       *tablePartState
	initialSize int64
}

func openRotatingFileSink(
	dir, fileStem, ext string,
	gzipEnabled bool,
	state *tablePartState,
) (*rotatingFileSink, int64, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, 0, fmt.Errorf("anansi: create %s dir %q: %w", ext, dir, err)
	}
	fullPath := tablePartPath(dir, fileStem, ext, state.partIndex, gzipEnabled)
	f, err := os.OpenFile(fullPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, 0, fmt.Errorf("anansi: open %s file %q: %w", ext, fullPath, err)
	}

	var initialSize int64
	if info, statErr := f.Stat(); statErr == nil {
		initialSize = info.Size()
	}
	if initialSize > 0 && state.bytesWritten == 0 && !state.hasData {
		state.bytesWritten = initialSize
		state.hasData = true
	}

	bw := bufio.NewWriterSize(f, 32<<10)
	var gz *gzip.Writer
	if gzipEnabled {
		gz = gzip.NewWriter(bw)
	}
	return &rotatingFileSink{
		path:        fullPath,
		file:        f,
		bw:          bw,
		gz:          gz,
		state:       state,
		initialSize: initialSize,
	}, initialSize, nil
}

func (s *rotatingFileSink) writeRecord(data []byte, isData bool) error {
	var err error
	if s.gz != nil {
		_, err = s.gz.Write(data)
	} else {
		_, err = s.bw.Write(data)
	}
	if err != nil {
		return err
	}
	s.state.bytesWritten += int64(len(data))
	if isData {
		s.state.hasData = true
	}
	return nil
}

func (s *rotatingFileSink) Flush() error {
	if s.gz != nil {
		if err := s.gz.Flush(); err != nil {
			return err
		}
	}
	return s.bw.Flush()
}

func (s *rotatingFileSink) Close() error {
	var errs []error
	if s.gz != nil {
		if err := s.gz.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.bw != nil {
		if err := s.bw.Flush(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
