// Phase 0 Jenkinsfile.
// Project is in planning stage: plan.txt, guide.txt, scrum/, and docker-compose
// files only. This pipeline:
//   - validates both docker-compose YAMLs parse and merge cleanly
//   - runs Gradle if a wrapper exists (skipped in Phase 0)
//   - reports build status back to Gitea
// Later phases extend with Docker build, integration tests against the stack,
// and (optionally) kind deploy of the microservices subset.

pipeline {
    agent any

    options {
        timestamps()
        timeout(time: 15, unit: 'MINUTES')
        buildDiscarder(logRotator(numToKeepStr: '20'))
    }

    environment {
        GRADLE_OPTS = '-Dorg.gradle.daemon=false'
        // Pin Gradle JVM to JDK 21. System default may be newer than Gradle supports.
        JAVA_HOME = '/Users/pavelrogozin/Library/Java/JavaVirtualMachines/temurin-21.0.5/Contents/Home'
        // /usr/local/bin holds docker (symlink to Docker.app); brew Jenkins LaunchAgent
        // strips PATH, so we must put it back explicitly.
        PATH      = "${JAVA_HOME}/bin:/usr/local/bin:/opt/homebrew/bin:${PATH}"
    }

    stages {
        stage('Checkout info') {
            steps {
                sh 'git --no-pager log -1 --pretty=format:"%h %an %s%n"'
            }
        }

        stage('Validate docker-compose') {
            steps {
                sh '''
                  set -e
                  docker compose -f docker-compose.yml config -q
                  echo "docker-compose.yml: OK"
                  if [ -f docker-compose.hadoop.yml ]; then
                    docker compose -f docker-compose.yml -f docker-compose.hadoop.yml config -q
                    echo "merged with docker-compose.hadoop.yml: OK"
                  fi
                '''
            }
        }

        stage('Gradle build & test') {
            when { expression { fileExists('gradlew') } }
            steps {
                sh './gradlew --version'
                sh './gradlew assemble test --no-daemon'
            }
            post {
                always {
                    junit allowEmptyResults: true, testResults: '**/build/test-results/test/*.xml'
                }
            }
        }

        stage('Coverage gate (>= 80%)') {
            when { expression { fileExists('gradlew') } }
            steps {
                // jacocoTestCoverageVerification fails the build when bundle
                // INSTRUCTION COVEREDRATIO < 0.80 (configured in trade-service).
                sh './gradlew jacocoTestReport jacocoTestCoverageVerification --no-daemon'
            }
            post {
                always {
                    archiveArtifacts artifacts: '**/build/reports/jacoco/**',
                                     allowEmptyArchive: true, fingerprint: false
                }
            }
        }

        stage('No Gradle yet') {
            when { expression { !fileExists('gradlew') } }
            steps {
                echo 'No Gradle wrapper found — skipping build. Add gradlew when implementing SLC-01.'
            }
        }
    }

    post {
        success {
            script { reportToGitea('success', 'Pipeline OK') }
        }
        failure {
            script { reportToGitea('failure', 'Pipeline failed') }
        }
        always {
            cleanWs(patterns: [[pattern: '**/build/**', type: 'INCLUDE']],
                    deleteDirs: true, notFailBuild: true)
        }
    }
}

// Reports build status to the Gitea commit. Token lives in Jenkins credentials.
def reportToGitea(String state, String description) {
    if (!env.GIT_COMMIT) { return }
    withCredentials([string(credentialsId: 'gitea-token', variable: 'GITEA_TOKEN')]) {
        sh """
          curl -s -X POST \
            "http://localhost:3000/api/v1/repos/pavel/bank-hadoop-kafka/statuses/${env.GIT_COMMIT}" \
            -H "Authorization: token \${GITEA_TOKEN}" \
            -H "Content-Type: application/json" \
            -d '{"context":"jenkins/bank-hadoop-kafka","state":"${state}","target_url":"${env.BUILD_URL}","description":"${description}"}' \
            > /dev/null || true
        """
    }
}
