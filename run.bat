@echo off
setlocal

set "PATH=C:\msys64\ucrt64\bin;%PATH%"
set "LLAMA_DIR=C:\Users\patri\models\llama-go"
set "CGO_LDFLAGS=-L%LLAMA_DIR% -L%LLAMA_DIR%/build -L%LLAMA_DIR%/build/src -L%LLAMA_DIR%/build/ggml/src -L%LLAMA_DIR%/build/common -L%LLAMA_DIR%/build/tools/mtmd -L%LLAMA_DIR%/build/tools/server -L%LLAMA_DIR%/build/vendor/hash -L%LLAMA_DIR%/build/vendor/cpp-httplib -LC:/msys64/ucrt64/lib -lssl -lcrypto -lws2_32 -lcrypt32"

:: Use the first argument as the model path, or default to Qwen3-0.6B-Q8_0.gguf
set "MODEL_PATH=%~1"
if "%MODEL_PATH%"=="" set "MODEL_PATH=C:\Users\patri\models\qwen3\Qwen3-0.6B-Q8_0.gguf"

go run . "%MODEL_PATH%"