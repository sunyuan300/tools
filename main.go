package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// 全局限流器：每秒最多100个请求，突发200个
var globalLimiter = rate.NewLimiter(100, 200)

// IP限流器映射
var (
	ipLimiters = make(map[string]*rate.Limiter)
	mu         sync.Mutex
)

// 获取IP对应的限流器，每个IP每秒最多10个请求
func getIPLimiter(ip string) *rate.Limiter {
	mu.Lock()
	defer mu.Unlock()

	limiter, exists := ipLimiters[ip]
	if !exists {
		limiter = rate.NewLimiter(10, 20)
		ipLimiters[ip] = limiter
	}
	return limiter
}

// 定期清理IP限流器
func cleanupLimiters() {
	ticker := time.NewTicker(1 * time.Hour)
	defer ticker.Stop()

	for range ticker.C {
		mu.Lock()
		// 清空所有限流器，避免内存泄漏
		ipLimiters = make(map[string]*rate.Limiter)
		mu.Unlock()
	}
}

type TableInfo struct {
	Name      string            `json:"name"`
	Columns   map[string]string `json:"columns"`
	Indexes   []string          `json:"indexes"`
	Keys      []string          `json:"keys"`
	CreateSQL string            `json:"createSQL"` // 完整的建表语句
}

type ComparisonResult struct {
	OnlyInA     []string             `json:"onlyInA"`
	OnlyInB     []string             `json:"onlyInB"`
	Common      []string             `json:"common"`
	Differences map[string]TableDiff `json:"differences"`
	TablesA     map[string]*TableInfo `json:"tablesA"` // 数据库A的所有表信息
	TablesB     map[string]*TableInfo `json:"tablesB"` // 数据库B的所有表信息
}

type TableDiff struct {
	TableName      string       `json:"tableName"`
	ColumnsOnlyInA []string     `json:"columnsOnlyInA"`
	ColumnsOnlyInB []string     `json:"columnsOnlyInB"`
	ColumnsDiff    []ColumnDiff `json:"columnsDiff"`
	IndexesOnlyInA []string     `json:"indexesOnlyInA"`
	IndexesOnlyInB []string     `json:"indexesOnlyInB"`
}

type ColumnDiff struct {
	ColumnName string `json:"columnName"`
	TypeInA    string `json:"typeInA"`
	TypeInB    string `json:"typeInB"`
}

type CompareOptions struct {
	IgnoreComments bool `json:"ignoreComments"`
	IgnoreCharset  bool `json:"ignoreCharset"`
	IgnoreCollate  bool `json:"ignoreCollate"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

func parseSQLFile(content string) map[string]*TableInfo {
	tables := make(map[string]*TableInfo)

	// 匹配完整的 CREATE TABLE 语句 (包括结尾部分)
	fullTableRegex := regexp.MustCompile(`(?is)(CREATE\s+TABLE\s+` + "`" + `?(\w+)` + "`" + `?\s*\(.*?\)\s*ENGINE[^;]*;?)`)
	fullMatches := fullTableRegex.FindAllStringSubmatch(content, -1)

	// 匹配 CREATE TABLE 语句的主体部分
	tableRegex := regexp.MustCompile(`(?is)CREATE\s+TABLE\s+` + "`" + `?(\w+)` + "`" + `?\s*\((.*?)\)\s*ENGINE`)
	matches := tableRegex.FindAllStringSubmatch(content, -1)

	// 创建完整SQL的映射
	fullSQLMap := make(map[string]string)
	for _, fullMatch := range fullMatches {
		if len(fullMatch) >= 3 {
			tableName := fullMatch[2]
			fullSQL := strings.TrimSpace(fullMatch[1])
			fullSQLMap[tableName] = fullSQL
		}
	}

	for _, match := range matches {
		if len(match) < 3 {
			continue
		}

		tableName := match[1]
		tableBody := match[2]

		table := &TableInfo{
			Name:      tableName,
			Columns:   make(map[string]string),
			Indexes:   []string{},
			Keys:      []string{},
			CreateSQL: fullSQLMap[tableName], // 保存完整建表语句
		}

		// 解析列定义
		lines := strings.Split(tableBody, "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}

			// 解析索引定义
			if strings.HasPrefix(line, "PRIMARY KEY") {
				table.Keys = append(table.Keys, line)
				// 提取主键索引
				indexRegex := regexp.MustCompile(`PRIMARY KEY\s+\((.*?)\)`)
				if match := indexRegex.FindStringSubmatch(line); len(match) > 1 {
					table.Indexes = append(table.Indexes, "PRIMARY KEY ("+match[1]+")")
				}
				continue
			}

			if strings.HasPrefix(line, "UNIQUE KEY") {
				table.Keys = append(table.Keys, line)
				// 提取唯一索引
				indexRegex := regexp.MustCompile(`UNIQUE KEY\s+` + "`" + `?(\w+)` + "`" + `?\s+\((.*?)\)`)
				if match := indexRegex.FindStringSubmatch(line); len(match) > 2 {
					table.Indexes = append(table.Indexes, "UNIQUE KEY "+match[1]+" ("+match[2]+")")
				}
				continue
			}

			if strings.HasPrefix(line, "KEY") {
				table.Keys = append(table.Keys, line)
				// 提取普通索引
				indexRegex := regexp.MustCompile(`KEY\s+` + "`" + `?(\w+)` + "`" + `?\s+\((.*?)\)`)
				if match := indexRegex.FindStringSubmatch(line); len(match) > 2 {
					table.Indexes = append(table.Indexes, "KEY "+match[1]+" ("+match[2]+")")
				}
				continue
			}

			if strings.HasPrefix(line, "CONSTRAINT") ||
				strings.HasPrefix(line, "FOREIGN KEY") {
				table.Keys = append(table.Keys, line)
				continue
			}

			// 解析列定义
			columnRegex := regexp.MustCompile("^`?(\\w+)`?\\s+(.+?)(?:,|$)")
			colMatch := columnRegex.FindStringSubmatch(line)
			if len(colMatch) >= 3 {
				columnName := colMatch[1]
				columnType := strings.TrimSuffix(strings.TrimSpace(colMatch[2]), ",")
				table.Columns[columnName] = columnType
			}
		}

		tables[tableName] = table
	}

	return tables
}

func compareTables(tablesA, tablesB map[string]*TableInfo, options CompareOptions) ComparisonResult {
	result := ComparisonResult{
		OnlyInA:     []string{},
		OnlyInB:     []string{},
		Common:      []string{},
		Differences: make(map[string]TableDiff),
	}

	// 找出各自独有的表
	for name := range tablesA {
		if _, exists := tablesB[name]; !exists {
			result.OnlyInA = append(result.OnlyInA, name)
		} else {
			result.Common = append(result.Common, name)
		}
	}

	for name := range tablesB {
		if _, exists := tablesA[name]; !exists {
			result.OnlyInB = append(result.OnlyInB, name)
		}
	}
	sort.Strings(result.OnlyInA)
	sort.Strings(result.OnlyInB)
	sort.Strings(result.Common)

	// 对比共有表的差异
	for _, tableName := range result.Common {
		tableA := tablesA[tableName]
		tableB := tablesB[tableName]

		diff := TableDiff{
			TableName:      tableName,
			ColumnsOnlyInA: []string{},
			ColumnsOnlyInB: []string{},
			ColumnsDiff:    []ColumnDiff{},
			IndexesOnlyInA: []string{},
			IndexesOnlyInB: []string{},
		}

		// 对比列
		for colName, colTypeA := range tableA.Columns {
			if colTypeB, exists := tableB.Columns[colName]; !exists {
				diff.ColumnsOnlyInA = append(diff.ColumnsOnlyInA, colName)
			} else {
				clearTypeA := cleanColumnType(colTypeA, options)
				clearTypeB := cleanColumnType(colTypeB, options)
				if clearTypeA != clearTypeB {
					diff.ColumnsDiff = append(diff.ColumnsDiff, ColumnDiff{
						ColumnName: colName,
						TypeInA:    clearTypeA,
						TypeInB:    clearTypeB,
					})
				}

			}
		}

		for colName := range tableB.Columns {
			if _, exists := tableA.Columns[colName]; !exists {
				diff.ColumnsOnlyInB = append(diff.ColumnsOnlyInB, colName)
			}
		}

		// 对比索引
		indexesA := make(map[string]bool)
		for _, idx := range tableA.Indexes {
			indexesA[idx] = true
		}

		indexesB := make(map[string]bool)
		for _, idx := range tableB.Indexes {
			indexesB[idx] = true
		}

		// 查找仅在A中存在的索引
		for _, idx := range tableA.Indexes {
			if !indexesB[idx] {
				diff.IndexesOnlyInA = append(diff.IndexesOnlyInA, idx)
			}
		}

		// 查找仅在B中存在的索引
		for _, idx := range tableB.Indexes {
			if !indexesA[idx] {
				diff.IndexesOnlyInB = append(diff.IndexesOnlyInB, idx)
			}
		}

		// 检查是否有差异
		if len(diff.ColumnsOnlyInA) > 0 || len(diff.ColumnsOnlyInB) > 0 || len(diff.ColumnsDiff) > 0 ||
			len(diff.IndexesOnlyInA) > 0 || len(diff.IndexesOnlyInB) > 0 {
			result.Differences[tableName] = diff
		}
	}

	return result
}

// 从列定义中移除指定的子句类型
func cleanColumnType(columnType string, options CompareOptions) string {
	result := columnType

	// 移除COMMENT子句
	if options.IgnoreComments {
		commentRegex := regexp.MustCompile(`\s+COMMENT\s+(?:'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*")`)
		result = commentRegex.ReplaceAllString(result, "")
	}

	// 移除COLLATE子句
	if options.IgnoreCollate {
		collateRegex := regexp.MustCompile(`\s+COLLATE\s+[a-zA-Z0-9_]+`)
		result = collateRegex.ReplaceAllString(result, "")
	}

	// 移除CHARACTER SET子句
	if options.IgnoreCharset {
		charsetRegex := regexp.MustCompile(`\s+CHARACTER\s+SET\s+[a-zA-Z0-9_]+`)
		result = charsetRegex.ReplaceAllString(result, "")
	}

	return strings.TrimSpace(result)
}

// 获取真实IP地址（考虑反向代理）
func getRealIP(r *http.Request) string {
	// 尝试从 X-Real-IP 获取
	if ip := r.Header.Get("X-Real-IP"); ip != "" {
		return ip
	}

	// 尝试从 X-Forwarded-For 获取（取第一个IP）
	if ips := r.Header.Get("X-Forwarded-For"); ips != "" {
		parts := strings.Split(ips, ",")
		if len(parts) > 0 {
			return strings.TrimSpace(parts[0])
		}
	}

	// 使用 RemoteAddr
	return strings.Split(r.RemoteAddr, ":")[0]
}

// CORS中间件
func enableCORS(w http.ResponseWriter, r *http.Request) {
	// 生产环境应该设置具体的域名
	allowedOrigin := os.Getenv("ALLOWED_ORIGIN")
	if allowedOrigin == "" {
		allowedOrigin = "*" // 开发环境
	}

	w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
	w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
}

// 限流中间件
func rateLimitMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 全局限流
		if !globalLimiter.Allow() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			json.NewEncoder(w).Encode(ErrorResponse{
				Error: "服务器繁忙，请稍后重试",
			})
			log.Printf("Global rate limit exceeded from IP: %s", getRealIP(r))
			return
		}

		// IP级别限流
		ip := getRealIP(r)
		limiter := getIPLimiter(ip)
		if !limiter.Allow() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			json.NewEncoder(w).Encode(ErrorResponse{
				Error: "请求过于频繁，请稍后重试",
			})
			log.Printf("IP rate limit exceeded: %s", ip)
			return
		}

		next(w, r)
	}
}

// 验证SQL文件内容
func validateSQLContent(content string) error {
	// 检查是否为空
	if strings.TrimSpace(content) == "" {
		return fmt.Errorf("文件内容为空")
	}

	// 检查是否包含 CREATE TABLE
	if !strings.Contains(strings.ToUpper(content), "CREATE TABLE") {
		return fmt.Errorf("文件不包含有效的 CREATE TABLE 语句")
	}

	// 检查危险的SQL命令（防止恶意上传）
	dangerousKeywords := []string{
		/*"DROP DATABASE",
		"DROP TABLE",
		"DELETE FROM",
		"TRUNCATE",
		"INSERT INTO",
		"UPDATE ",
		"GRANT ",
		"REVOKE ",*/
	}

	upperContent := strings.ToUpper(content)
	for _, keyword := range dangerousKeywords {
		if strings.Contains(upperContent, keyword) {
			return fmt.Errorf("文件包含不允许的SQL命令: %s", keyword)
		}
	}

	return nil
}

func compareHandler(w http.ResponseWriter, r *http.Request) {
	enableCORS(w, r)

	if r.Method == "OPTIONS" {
		w.WriteHeader(http.StatusOK)
		return
	}

	if r.Method != "POST" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		json.NewEncoder(w).Encode(ErrorResponse{Error: "Method not allowed"})
		return
	}

	// 设置30秒超时
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	// 在goroutine中处理请求，支持超时取消
	done := make(chan struct{})
	var result ComparisonResult
	var processingError error

	go func() {
		defer close(done)

		// 解析multipart form - 限制为5MB
		err := r.ParseMultipartForm(5 << 20) // 5 MB max
		if err != nil {
			processingError = fmt.Errorf("文件大小超过限制（最大5MB）")
			return
		}

		// 读取两个文件
		fileA, headerA, err := r.FormFile("fileA")
		if err != nil {
			processingError = fmt.Errorf("缺少文件A")
			return
		}
		defer fileA.Close()

		fileB, headerB, err := r.FormFile("fileB")
		if err != nil {
			processingError = fmt.Errorf("缺少文件B")
			return
		}
		defer fileB.Close()

		// 验证文件扩展名
		if !strings.HasSuffix(strings.ToLower(headerA.Filename), ".sql") {
			processingError = fmt.Errorf("文件A必须是.sql格式")
			return
		}
		if !strings.HasSuffix(strings.ToLower(headerB.Filename), ".sql") {
			processingError = fmt.Errorf("文件B必须是.sql格式")
			return
		}

		// 读取对比选项
		options := CompareOptions{
			IgnoreComments: r.FormValue("ignoreComments") == "true",
			IgnoreCharset:  r.FormValue("ignoreCharset") == "true",
			IgnoreCollate:  r.FormValue("ignoreCollate") == "true",
		}

		// 限制读取大小
		contentA, err := io.ReadAll(io.LimitReader(fileA, 5<<20)) // 最多读取5MB
		if err != nil {
			processingError = fmt.Errorf("无法读取文件A")
			return
		}

		contentB, err := io.ReadAll(io.LimitReader(fileB, 5<<20))
		if err != nil {
			processingError = fmt.Errorf("无法读取文件B")
			return
		}

		// 验证SQL内容
		if err := validateSQLContent(string(contentA)); err != nil {
			processingError = fmt.Errorf("文件A验证失败: %v", err)
			return
		}

		if err := validateSQLContent(string(contentB)); err != nil {
			processingError = fmt.Errorf("文件B验证失败: %v", err)
			return
		}

		// 解析SQL文件
		tablesA := parseSQLFile(string(contentA))
		tablesB := parseSQLFile(string(contentB))

		if len(tablesA) == 0 {
			processingError = fmt.Errorf("文件A中没有找到有效的表结构")
			return
		}

		if len(tablesB) == 0 {
			processingError = fmt.Errorf("文件B中没有找到有效的表结构")
			return
		}

		// 对比表结构
		result = compareTables(tablesA, tablesB, options)
		// 添加完整的表信息到结果中
		result.TablesA = tablesA
		result.TablesB = tablesB
	}()

	// 等待处理完成或超时
	select {
	case <-ctx.Done():
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestTimeout)
		json.NewEncoder(w).Encode(ErrorResponse{
			Error: "处理超时，请检查文件大小或复杂度",
		})
		log.Printf("Request timeout from IP: %s", getRealIP(r))
		return
	case <-done:
		if processingError != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(ErrorResponse{
				Error: processingError.Error(),
			})
			log.Printf("Processing error from IP %s: %v", getRealIP(r), processingError)
			return
		}

		// 返回JSON结果
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(result); err != nil {
			log.Printf("Failed to encode response: %v", err)
		}
	}
}

// 健康检查端点
func healthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{
		"status": "ok",
		"time":   time.Now().Format(time.RFC3339),
	})
}

func main() {
	// 启动限流器清理协程
	go cleanupLimiters()

	// 注册路由
	http.HandleFunc("/api/compare", rateLimitMiddleware(compareHandler))
	http.HandleFunc("/health", healthHandler)

	// 从环境变量读取端口
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	log.Printf("Server starting on port %s", port)
	log.Printf("API endpoint: http://localhost:%s/api/compare", port)
	log.Printf("Health check: http://localhost:%s/health", port)

	if err := http.ListenAndServe(":"+port, nil); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}
