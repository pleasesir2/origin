@echo off
setlocal enabledelayedexpansion
echo ========================================
echo   PlayMore Code Generator Suite
echo   (RPC DSL + Protocol ID + Proto)
echo ========================================
echo.

REM Get project root directory (where this script is located)
set PROJECT_ROOT=%~dp0
set PROJECT_ROOT=%PROJECT_ROOT:~0,-1%

echo Project Root: %PROJECT_ROOT%

REM ============================================================
REM   JDK 解析（优先级：命令行参数 > 环境变量 > .codegen.env > JAVA_HOME > PATH）
REM ============================================================

set CODEGEN_JDK_HOME=

REM 1) 命令行参数 JDK_HOME=xxx
for %%A in (%*) do (
    set ARG=%%~A
    if /I "!ARG:~0,9!"=="JDK_HOME=" (
        set CODEGEN_JDK_HOME=!ARG:~9!
    )
)

REM 2) 环境变量 PLAYMORE_JDK_HOME
if "!CODEGEN_JDK_HOME!"=="" if not "%PLAYMORE_JDK_HOME%"=="" (
    set CODEGEN_JDK_HOME=%PLAYMORE_JDK_HOME%
)

REM 3) 项目根目录的 .codegen.env 文件
if "!CODEGEN_JDK_HOME!"=="" if exist "%PROJECT_ROOT%\.codegen.env" (
    for /f "usebackq tokens=1,* delims==" %%K in ("%PROJECT_ROOT%\.codegen.env") do (
        if /I "%%K"=="JDK_HOME" set CODEGEN_JDK_HOME=%%L
    )
)

REM 4) 系统 JAVA_HOME
if "!CODEGEN_JDK_HOME!"=="" if not "%JAVA_HOME%"=="" (
    set CODEGEN_JDK_HOME=%JAVA_HOME%
)

REM 解析出 javac/java 可执行文件路径
if not "!CODEGEN_JDK_HOME!"=="" (
    REM 去除引号
    set CODEGEN_JDK_HOME=!CODEGEN_JDK_HOME:"=!
    set JAVAC_BIN=!CODEGEN_JDK_HOME!\bin\javac.exe
    set JAVA_BIN=!CODEGEN_JDK_HOME!\bin\java.exe
    if not exist "!JAVAC_BIN!" (
        echo [ERROR] Configured JDK_HOME is invalid: !CODEGEN_JDK_HOME!
        echo         javac.exe not found at: !JAVAC_BIN!
        pause
        exit /b 1
    )
    echo Using JDK: !CODEGEN_JDK_HOME!
) else (
    REM 5) 兜底：从 PATH 中查找 javac
    where javac >nul 2>&1
    if %ERRORLEVEL% neq 0 (
        echo [ERROR] javac not found.
        echo         Please configure JDK in one of:
        echo           - Command line:  generate.bat JDK_HOME=E:\jdk25\jdk-25+36
        echo           - Env variable:  set PLAYMORE_JDK_HOME=E:\jdk25\jdk-25+36
        echo           - File:          create %PROJECT_ROOT%\.codegen.env with: JDK_HOME=E:\jdk25\jdk-25+36
        echo           - System:        set JAVA_HOME or add javac to PATH
        pause
        exit /b 1
    )
    set JAVAC_BIN=javac
    set JAVA_BIN=java
    echo Using JDK from PATH (no JDK_HOME configured)
)

REM 打印 JDK 版本（诊断信息）
"!JAVAC_BIN!" -version
echo.

REM ============================================================
REM   MAVEN 解析（优先级：命令行参数 > 环境变量 > .codegen.env > MAVEN_HOME > PATH）
REM ============================================================

set CODEGEN_MAVEN_HOME=

REM 1) 命令行参数 MAVEN_HOME=xxx
for %%A in (%*) do (
    set ARG=%%~A
    if /I "!ARG:~0,11!"=="MAVEN_HOME=" (
        set CODEGEN_MAVEN_HOME=!ARG:~11!
    )
)

REM 2) 环境变量 PLAYMORE_MAVEN_HOME
if "!CODEGEN_MAVEN_HOME!"=="" if not "%PLAYMORE_MAVEN_HOME%"=="" (
    set CODEGEN_MAVEN_HOME=%PLAYMORE_MAVEN_HOME%
)

REM 3) 项目根目录的 .codegen.env 文件
if "!CODEGEN_MAVEN_HOME!"=="" if exist "%PROJECT_ROOT%\.codegen.env" (
    for /f "usebackq tokens=1,* delims==" %%K in ("%PROJECT_ROOT%\.codegen.env") do (
        if /I "%%K"=="MAVEN_HOME" set CODEGEN_MAVEN_HOME=%%L
    )
)

REM 4) 系统 MAVEN_HOME
if "!CODEGEN_MAVEN_HOME!"=="" if not "%MAVEN_HOME%"=="" (
    set CODEGEN_MAVEN_HOME=%MAVEN_HOME%
)

REM 解析出 mvn 可执行文件路径
if not "!CODEGEN_MAVEN_HOME!"=="" (
    REM 去除引号
    set CODEGEN_MAVEN_HOME=!CODEGEN_MAVEN_HOME:"=!
    set MVN_BIN=!CODEGEN_MAVEN_HOME!\bin\mvn.cmd
    if not exist "!MVN_BIN!" (
        echo [ERROR] Configured MAVEN_HOME is invalid: !CODEGEN_MAVEN_HOME!
        echo         mvn.cmd not found at: !MVN_BIN!
        pause
        exit /b 1
    )
    echo Using Maven: !CODEGEN_MAVEN_HOME!
) else (
    REM 5) 兜底：从 PATH 中查找 mvn
    where mvn >nul 2>&1
    if %ERRORLEVEL% neq 0 (
        echo [ERROR] mvn not found.
        echo         Please configure Maven in one of:
        echo           - Command line:  generate.bat MAVEN_HOME=G:\Download\apache-maven-3.9.11
        echo           - Env variable:  set PLAYMORE_MAVEN_HOME=G:\Download\apache-maven-3.9.11
        echo           - File:          create %PROJECT_ROOT%\.codegen.env with: MAVEN_HOME=G:\Download\apache-maven-3.9.11
        echo           - System:        set MAVEN_HOME or add mvn to PATH
        pause
        exit /b 1
    )
    set MVN_BIN=mvn
    echo Using Maven from PATH (no MAVEN_HOME configured)
)

REM mvn 要求 JAVA_HOME 已设置：未设置时用解析出的 codegen JDK 充当
if "!JAVA_HOME!"=="" if not "!CODEGEN_JDK_HOME!"=="" (
    set "JAVA_HOME=!CODEGEN_JDK_HOME!"
    echo JAVA_HOME not set, using codegen JDK as JAVA_HOME: !JAVA_HOME!
)
echo.

REM 解析 Maven 本地仓库（供 javac/java 定位 codegen 依赖 jar）
REM 注意：if exist 的带引号路径在本机 cmd 上不可靠，下面的检查一律不加引号
set LOCAL_REPO=
for /f "delims=" %%R in ('call "!MVN_BIN!" -q help:evaluate -Dexpression=settings.localRepository -DforceStdout 2^>nul') do set LOCAL_REPO=%%R
if not exist !LOCAL_REPO!\com\google\protobuf\protobuf-java\3.25.5\protobuf-java-3.25.5.jar (
    if exist !CODEGEN_MAVEN_HOME!\repository\com\google\protobuf\protobuf-java\3.25.5\protobuf-java-3.25.5.jar set LOCAL_REPO=!CODEGEN_MAVEN_HOME!\repository
)
if not exist !LOCAL_REPO!\com\google\protobuf\protobuf-java\3.25.5\protobuf-java-3.25.5.jar set LOCAL_REPO=%USERPROFILE%\.m2\repository
echo Local Maven Repository: !LOCAL_REPO!
set PROTOBUF_JAR=!LOCAL_REPO!\com\google\protobuf\protobuf-java\3.25.5\protobuf-java-3.25.5.jar
if not exist !PROTOBUF_JAR! (
    echo Downloading protobuf-java...
    call "!MVN_BIN!" -q dependency:get -Dartifact=com.google.protobuf:protobuf-java:3.25.5 -Denforcer.skip=true
)
REM ProtocolIdCodeGenerator 读 codegen/*.yml 需要 snakeyaml
set SNAKEYAML_JAR=!LOCAL_REPO!\org\yaml\snakeyaml\2.6\snakeyaml-2.6.jar
if not exist !SNAKEYAML_JAR! (
    echo Downloading snakeyaml...
    call "!MVN_BIN!" -q dependency:get -Dartifact=org.yaml:snakeyaml:2.6 -Denforcer.skip=true
)
if not exist !SNAKEYAML_JAR! (
    echo [ERROR] snakeyaml not found: !SNAKEYAML_JAR!
    echo         Offline? Please run manually once you are online:
    echo           mvn dependency:get -Dartifact=org.yaml:snakeyaml:2.6
    pause
    exit /b 1
)

set CODEGEN_CP=!PROTOBUF_JAR!;!SNAKEYAML_JAR!

REM Compile code generators
echo [1/8] Compiling code generators...
cd /d "%PROJECT_ROOT%"

REM Compile all generator source files
set CODEGEN_SRC=%PROJECT_ROOT%\codegen\src\main\java\org\playmore\codegen
set CODEGEN_OUT=%PROJECT_ROOT%\build\codegen

if not exist "%CODEGEN_OUT%" mkdir "%CODEGEN_OUT%"

"!JAVAC_BIN!" -encoding UTF-8 -cp "!CODEGEN_CP!" -d "%CODEGEN_OUT%" "%CODEGEN_SRC%\RpcDslParser.java" "%CODEGEN_SRC%\RpcCodeGenerator.java" "%CODEGEN_SRC%\RpcVertxStubGenerator.java" "%CODEGEN_SRC%\ProtocolIdCodeGenerator.java"
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Compilation failed.
    pause
    exit /b 1
)
echo [OK] Compilation succeeded.

REM Run RPC code generator (playmore.rpc -> transport.proto + Provider + Sink)
echo.
echo [3/8] Running RPC code generator (playmore.rpc)...
"!JAVA_BIN!" -cp "%CODEGEN_OUT%" org.playmore.codegen.RpcCodeGenerator "%PROJECT_ROOT%"
if %ERRORLEVEL% neq 0 (
    echo [ERROR] RPC code generation failed.
    pause
    exit /b 1
)

REM Allocate protocol IDs (cmdId) and generate *Cmd / ProtocolMessages / catalog.
REM 排在 RPC 生成器之后、protobuf:compile 之前。
echo.
echo [4/8] Running Protocol ID code generator (cmdId allocation)...
"!JAVA_BIN!" -cp "%CODEGEN_OUT%;!SNAKEYAML_JAR!" org.playmore.codegen.ProtocolIdCodeGenerator "%PROJECT_ROOT%"
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Protocol ID code generation failed.
    pause
    exit /b 1
)

REM Compile proto files（message + grpc-java + Vert.x Future stub 全部由
REM 各模块 pom 的 ascopes protobuf-maven-plugin 一次产出到 target/）
REM   common    —— 12 个业务 proto
REM   transport —— 4 个传输层 proto（transport / gateway_disconnect / server_type / route_scope）
echo.
echo [6/8] Compiling proto files...
cd /d "%PROJECT_ROOT%"
call "!MVN_BIN!" generate-sources -pl common,transport -Denforcer.skip=true -q
if %ERRORLEVEL% neq 0 (
    echo [WARN] Proto compilation failed. You may need to run 'mvn generate-sources -pl common,transport' manually.
) else (
    echo [OK] Proto compilation succeeded.
)

REM Verify generated files
echo.
echo [7/8] Verifying generated files...
if exist "%PROJECT_ROOT%\codegen\protocol-id-registry.yml" (
    echo [OK] protocol-id-registry.yml exists.
) else (
    echo [WARN] protocol-id-registry.yml not found!
)
if exist "%PROJECT_ROOT%\common\src\main\java\org\playmore\common\login\LoginCmd.java" (
    echo [OK] Protocol ID constant classes exist.
) else (
    echo [WARN] Protocol ID constant classes not found!
)
if exist "%PROJECT_ROOT%\transport\src\main\java\org\playmore\common\transport\TransportCmd.java" (
    echo [OK] Transport-module cmd classes exist.
) else (
    echo [WARN] Transport-module cmd classes not found!
)
if exist "%PROJECT_ROOT%\transport\src\main\java\org\playmore\common\protocol\ProtocolMessages.java" (
    echo [OK] ProtocolMessages exists.
) else (
    echo [WARN] ProtocolMessages not found!
)
if exist "%PROJECT_ROOT%\transport\src\main\proto\transport.proto" (
    echo [OK] transport.proto exists.
) else (
    echo [WARN] transport.proto not found!
)
if exist "%PROJECT_ROOT%\transport\src\main\java\org\playmore\common\transport\proto\RpcGameServiceGrpcService.java" (
    echo [OK] Vert.x 4.5 self-hosted RPC stubs exist.
) else (
    echo [WARN] Vert.x 4.5 self-hosted RPC stubs not found!
)
if exist "%PROJECT_ROOT%\game\src\main\resources\transport-generated.conf" (
    echo [OK] transport-generated.conf exists.
) else (
    echo [WARN] transport-generated.conf not found!
)
if exist "%PROJECT_ROOT%\game\src\main\java\org\playmore\game\module\TransportSinkModule.java" (
    echo [OK] Guice Sink binding modules exist.
) else (
    echo [WARN] Guice Sink binding modules not found!
)
if exist "%PROJECT_ROOT%\docs\rpc-catalog.md" (
    echo [OK] rpc-catalog.md exists.
) else (
    echo [WARN] rpc-catalog.md not found!
)

REM Clean up build artifacts
echo.
echo [8/8] Cleaning up temp files...
rd /s /q "%CODEGEN_OUT%" 2>nul
echo [OK] Cleanup done.

echo.
echo ========================================
echo   Code generation completed!
echo   Generated files:
echo     [RPC DSL: playmore.rpc]
echo     - transport/src/main/proto/transport.proto
echo     - transport/.../grpc/provider/*Provider.java
echo     - transport/.../grpc/sink/*Sink.java
echo     - {module}/src/main/resources/transport-generated.conf
echo     - {module}/.../module/TransportSinkModule.java (Guice Sink binding)
echo     - docs/rpc-catalog.md (RPC interface map)
echo     [Protocol ID: codegen/protocol-segments.yml]
echo     - codegen/protocol-id-registry.yml (cmdId ledger)
echo     - common/.../*Cmd.java + transport/.../*Cmd.java (cmdId constants)
echo     - transport/.../protocol/ProtocolMessages.java
echo     - docs/protocol-catalog.json
echo     - common^|transport/target/.../Proto*.java (Proto compile)
echo   Please refresh your IDE (Reimport Maven)
echo   to see the generated files.
echo ========================================
pause
