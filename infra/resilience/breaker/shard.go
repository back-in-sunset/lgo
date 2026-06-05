package breaker

import (
	_ "unsafe" // 导入 unsafe 包以使用 go:linkname 进行函数链接
)

//go:linkname fastrand runtime.fastrand
func fastrand() uint32
