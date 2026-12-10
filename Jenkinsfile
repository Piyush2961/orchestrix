// Orchestrix CI on Jenkins: lint -> unit tests -> images -> docker compose stack -> smoke suite.
//
// Agent requirements: git, curl, Docker with the compose plugin. uv (and the Python it needs)
// is installed into the workspace on first use, so no Python is required on the agent.
// Plugins: Pipeline, Git, JUnit (all in the suggested set).

pipeline {
    agent any

    options {
        timestamps()
        timeout(time: 30, unit: 'MINUTES')
        disableConcurrentBuilds()   // the stack publishes fixed ports
        buildDiscarder(logRotator(numToKeepStr: '30'))
    }

    environment {
        UV_INSTALL_DIR = "${WORKSPACE}/.tools"
        UV_CACHE_DIR = "${WORKSPACE}/.tools/uv-cache"
        UV_PYTHON_INSTALL_DIR = "${WORKSPACE}/.tools/python"
        PATH = "${WORKSPACE}/.tools:${PATH}"
        // One compose project per job, so parallel jobs on one agent don't collide.
        COMPOSE_PROJECT_NAME = "orx-${env.JOB_NAME.replaceAll('[^A-Za-z0-9]', '-').toLowerCase()}"
        ORX_PORT = '18000'
        SMOKE = "orx-smoke-${BUILD_NUMBER}"
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
                sh 'mkdir -p reports'
            }
        }

        stage('Setup') {
            steps {
                sh '''
                    command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | env INSTALLER_NO_MODIFY_PATH=1 sh
                    uv --version
                    uv sync --locked --python 3.12
                '''
            }
        }

        stage('Lint') {
            steps {
                sh '''
                    uv run ruff check .
                    uv run ruff format --check .
                    uv run mypy
                '''
            }
        }

        stage('Unit tests') {
            steps {
                sh 'uv run pytest -q -m "not integration" --junitxml=reports/unit.xml'
            }
        }

        stage('Build images') {
            steps {
                sh 'docker compose build'
            }
        }

        stage('Stack up') {
            steps {
                sh 'docker compose up -d --wait'
            }
        }

        stage('Smoke suite') {
            steps {
                // Runs inside the compose network (the `cli` service), then copies the reports out:
                // works whether this agent is a VM or itself a container next to the stack.
                sh '''
                    status=0
                    docker compose --profile tools run --name "$SMOKE" --user 10001 cli \
                        run examples/suites/ci_smoke.yaml -v --commit "${GIT_COMMIT:-}" \
                        --junit /tmp/r/smoke.xml --html /tmp/r/smoke.html || status=$?
                    docker cp "$SMOKE:/tmp/r/." reports/ || true
                    docker rm -f "$SMOKE" >/dev/null 2>&1 || true
                    exit $status
                '''
            }
        }
    }

    post {
        always {
            sh 'docker rm -f "$SMOKE" >/dev/null 2>&1 || true'
            sh 'mkdir -p reports && docker compose logs --no-color --tail 200 > reports/compose.log 2>&1 || true'
            junit testResults: 'reports/*.xml', allowEmptyResults: true
            archiveArtifacts artifacts: 'reports/**', allowEmptyArchive: true
            sh 'docker compose --profile tools down -v --remove-orphans || true'
        }
    }
}
