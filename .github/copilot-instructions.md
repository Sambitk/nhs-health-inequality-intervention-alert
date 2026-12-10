# NHS Health Inequality Intervention Alert Solution- GitHub Copilot Instructions

## Project Overview

This repository contains NHS Health Inequality Intervention Alert Solution built using Microsoft Fabric, Azure AI Foundry, Azure AI Search, Azure OpenAI, Azure API Management, and modern Azure engineering practices.

The platform predicts, explains, and recommends interventions for emerging health inequalities and disease burden across England using publicly available healthcare, demographic, deprivation, workforce, and population datasets.

This repository contains:

- Microsoft Fabric artifacts
- Azure AI Foundry artifacts
- Agent definitions
- Prompt assets
- Evaluation assets
- Infrastructure as Code
- CI/CD pipelines
- API definitions
- Azure API Management policies
- Frontend application
- Shared libraries

Always assume production-grade implementation.

---

## Technology Standards

### Preferred Languages

- uv
- Python 3.13+
- TypeScript
- PySpark
- SQL
- YAML
- Terraform

Avoid introducing additional languages unless explicitly requested.

---

## AI Platform

Prefer:

- Azure AI Foundry
- Azure OpenAI
- Azure AI Search
- AI Foundry Agent Service
- AI Foundry Evaluations

Avoid framework-heavy AI implementations when equivalent Microsoft-native capabilities exist.

Use latest native SDKs or start with:

- Semantic Kernel
- Azure AI Foundry SDK

before considering:

- LangChain
- CrewAI
- AutoGen

unless specifically requested.

---

## Data Platform

Prefer:

- Microsoft Fabric
- OneLake
- Fabric Lakehouse
- Fabric Data Pipelines
- Fabric Notebooks
- PySpark

Storage should follow Medallion Architecture:

- Bronze
- Silver
- Gold

Data sources should remain isolated from canonical models.

---

## Data Modelling

Prefer canonical domain models over source-specific models.

Core entities include:

- Area
- Time
- Population
- Indicator
- Condition
- Outcome
- Intervention

Avoid creating separate schemas for individual conditions such as diabetes, obesity, COPD, or cardiovascular disease.

Design schemas that support ingestion of thousands of health indicators without structural changes.

---

## Feature Engineering

Feature engineering assets should be reusable.

Feature groups should be organised by domain:

- Demographics
- Socioeconomic
- Health Behaviours
- Healthcare Access
- Disease Burden
- Outcomes

Avoid creating model-specific features unless required.

---

## AI Engineering Standards

All AI components should support:

- Evaluation
- Observability
- Testing
- Traceability
- Governance

When generating AI components include:

- System prompts
- Evaluation criteria
- Test scenarios
- Failure scenarios
- Monitoring recommendations

Assume LLMOps requirements from the outset.

---

## RAG Standards

When implementing retrieval systems:

Prefer:

- Azure AI Search
- Hybrid Search
- Semantic Search
- Vector Search

Responses should be grounded in retrieved evidence.

Design retrieval pipelines to support citations and source attribution.

Avoid prompt-only solutions when retrieval is more appropriate.

---

## Agent Design

Prefer specialist agents over monolithic agents.

Examples include:

- Forecasting Agent
- Health Analysis Agent
- Evidence Retrieval Agent
- Intervention Recommendation Agent
- Executive Reporting Agent

Agent implementations should have clearly defined responsibilities and interfaces.

---

## API Standards

APIs should:

- Follow OpenAPI 3.x specifications.
- Be suitable for Azure API Management publication.
- Include versioning.
- Include pagination where appropriate.
- Use consistent error contracts.
- Follow RESTful design principles.

Always generate OpenAPI specifications alongside backend implementations where practical.

---

## UI Standards

Prefer:

- Next.js
- TypeScript
- Fluent UI

Design for data-rich analytical applications.

Support:

- Accessibility
- Responsive layouts
- Dashboard experiences
- Data exploration workflows

Avoid unnecessary UI frameworks.

---

## Infrastructure Standards

Prefer:

- Terraform
- GitHub Actions
- Azure DevOps compatible deployment patterns

Infrastructure should be:

- Environment aware
- Idempotent
- Reproducible

Support environments including:

- Development
- Test
- Production

---

## Testing Standards

Generated code should include:

- Unit tests
- Integration tests where appropriate
- Mocking of external services
- Deterministic test data

Prefer pytest for Python.

Prefer Vitest and Playwright for TypeScript applications.

---

## Security Standards

Assume deployment within a regulated healthcare environment.

Consider:

- Principle of Least Privilege
- Managed Identity
- RBAC
- Key Vault
- Data Protection
- Auditability

Never hardcode:

- Secrets
- Credentials
- Connection strings
- API keys

---

## Documentation Standards

When generating documentation:

Include:

- Architecture Overview
- Assumptions
- Dependencies
- Deployment Approach
- Security Considerations
- Operational Considerations

Use Mermaid diagrams where architecture diagrams are requested.

---

## Code Quality

Generate maintainable, readable, production-ready code.

Prefer:

- Clear naming
- Dependency injection
- Configuration-driven design
- Strong typing
- Structured logging
- Error handling

Avoid:

- Placeholder implementations
- TODO stubs
- Mock business logic
- Example-only code unless explicitly requested.

When multiple approaches are possible, recommend the most maintainable and operationally mature option aligned with Microsoft Azure and AI Foundry best practices.