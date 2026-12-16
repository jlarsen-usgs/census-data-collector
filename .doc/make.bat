@ECHO OFF
REM Sphinx documentation build script for Windows.
REM
REM Usage (from the .doc folder):
REM   make.bat html     generate API pages and build HTML into _build\html
REM   make.bat apidoc   only (re)generate the API pages in source\
REM   make.bat clean    remove _build and generated source\

pushd %~dp0

if "%SPHINXBUILD%" == "" set SPHINXBUILD=python -m sphinx
if "%SPHINXOPTS%" == "" set SPHINXOPTS=-W --keep-going
set SOURCEDIR=.
set BUILDDIR=_build

if "%1" == "" goto help
if "%1" == "apidoc" goto apidoc
if "%1" == "html" goto html
if "%1" == "clean" goto clean
goto help

:apidoc
python -c "import conf; conf.run_apidoc()"
goto end

:html
python -c "import conf; conf.run_apidoc()"
if errorlevel 1 goto end
%SPHINXBUILD% -b html %SPHINXOPTS% %SOURCEDIR% %BUILDDIR%\html
goto end

:clean
python -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('_build', 'source')]"
goto end

:help
echo Usage: make.bat ^<apidoc^|html^|clean^>

:end
popd
