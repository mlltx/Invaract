// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { remarkBaseLinks } from './remark-base-links.mjs';

// Overridable so CI can build a PR preview at its own sub-path
// (/Invaract/pr-preview/pr-<n>/) without changing content — see
// .github/workflows/deploy-docs.yml and remark-base-links.mjs.
const base = process.env.DOCS_BASE_PATH ?? '/';

export default defineConfig({
	site: 'https://invaract.com',
	base,
	markdown: {
		remarkPlugins: [[remarkBaseLinks, base]],
	},
	integrations: [
		starlight({
			title: 'Invaract',
			description:
				'Execution assurance for data jobs: check what a Spark, Apache Beam or Python job is about to read and write against a contract, and stop a bad write before it happens.',
			logo: {
				light: './src/assets/invaract-mark-light.svg',
				dark: './src/assets/invaract-mark-dark.svg',
				alt: 'Invaract',
			},
			social: [
				{ icon: 'github', label: 'GitHub', href: 'https://github.com/mlltx/Invaract' },
			],
			editLink: {
				baseUrl: 'https://github.com/mlltx/Invaract/edit/main/docs-site/',
			},
			lastUpdated: true,
			pagination: true,
			favicon: '/favicon.svg',
			sidebar: [
				{
					label: 'Introduction',
					items: [
						{ label: 'What is Invaract?', slug: 'introduction/what-is-this' },
						{ label: 'Three Bad Writes, Stopped', slug: 'introduction/three-bad-writes' },
						{ label: 'Why use it?', slug: 'introduction/why-use-it' },
						{ label: 'How It Compares', slug: 'introduction/how-it-compares' },
					],
				},
				{
					label: 'Getting Started',
					items: [
						{ label: 'Run on Your Spark Platform', slug: 'getting-started/run-on-your-platform' },
						{ label: 'Run on Your Beam Pipelines', slug: 'getting-started/run-on-beam' },
						{ label: 'Roll Out Across Your Platform', slug: 'getting-started/roll-out-across-your-platform' },
						{ label: 'Quick Start for Python', slug: 'getting-started/python-quick-start' },
						{ label: 'Build from Source', slug: 'getting-started/installation' },
						{ label: 'Try the Demo', slug: 'getting-started/quick-start' },
						{ label: 'Demo: Block a Bad Write', slug: 'getting-started/first-contract' },
					],
				},
				{
					label: 'Guides',
					items: [
						{
							label: 'Install',
							items: [
								{ label: 'Install on Spark', slug: 'guides/installing-the-enforcement-rule' },
								{ label: 'Use with Spark 4 (Beta)', slug: 'guides/using-invaract-with-spark-4' },
								{ label: 'Install and Configure in Code', slug: 'guides/calling-invaract-explicitly' },
								{ label: 'Use the Jar from Maven or Gradle', slug: 'guides/using-prebuilt-jars-without-sbt' },
								{ label: 'Use with Apache Beam (Java)', slug: 'guides/using-invaract-with-apache-beam' },
								{ label: 'Use with Beam Python Pipelines', slug: 'guides/using-invaract-with-beam-python' },
							],
						},
						{
							label: 'Python Jobs',
							items: [
								{ label: 'Move a Python Job to Invaract', slug: 'guides/using-invaract-with-python' },
								{ label: 'Write pandas Frames', slug: 'guides/python-pandas-frames' },
								{ label: 'Use Polars Frames', slug: 'guides/python-polars-frames' },
								{ label: 'Check Data Values at Run Time', slug: 'guides/checking-data-values-at-run-time' },
								{ label: 'Catch Reads and Writes Around Invaract', slug: 'guides/python-unchecked-reads-and-writes' },
								{ label: 'Set Up a Python Platform', slug: 'guides/python-platform-setup' },
								{ label: "Attach to Jobs You Don't Own", slug: 'guides/attaching-invaract-to-python-jobs' },
							],
						},
						{
							label: 'Write Contracts',
							items: [
								{ label: 'Infer a Starting Contract (Dry Run)', slug: 'guides/dry-run-mode' },
								{ label: 'Write a Contract', slug: 'guides/writing-a-contract' },
								{ label: 'Bring Contracts from Other Tools', slug: 'guides/bring-existing-contracts' },
								{ label: 'Declare Input and Output Types', slug: 'guides/declaring-input-and-output-types' },
								{ label: 'Map Outputs to Their Inputs', slug: 'guides/mapping-outputs-to-inputs' },
								{ label: 'Enforce Transformation Shape Rules', slug: 'guides/enforcing-transformation-rules' },
								{ label: 'Enforce Row-Level DML Rules', slug: 'guides/enforcing-dml-rules' },
								{ label: 'Verify Static Data Quality', slug: 'guides/verifying-static-data-quality' },
								{ label: 'Data Quality Rule Examples', slug: 'guides/data-quality-rule-examples' },
								{ label: 'Require Catalog Registration', slug: 'guides/requiring-catalog-registration' },
								{ label: 'Check Contract Compatibility', slug: 'guides/checking-contract-compatibility' },
							],
						},
						{
							label: 'Run a Platform',
							items: [
								{ label: 'Lock Settings for a Platform', slug: 'guides/locking-settings-for-a-platform' },
								{ label: 'Enforce an Organizational Policy', slug: 'guides/enforcing-organizational-policy' },
								{ label: 'Restrict Where a Job Runs', slug: 'guides/restricting-where-a-job-runs' },
								{ label: 'Roll Out Across Beam Pipelines', slug: 'guides/rolling-out-on-beam' },
								{ label: 'Manage Data Quality Rules Across Teams', slug: 'guides/managing-data-quality-rules' },
								{ label: 'Resolve Dataset Locations at Runtime', slug: 'guides/resolving-dataset-locations' },
								{ label: 'Use a Contract Registry', slug: 'guides/using-a-contract-registry' },
							],
						},
						{
							label: 'Report and Trace',
							items: [
								{ label: 'Configure a Notification Sink', slug: 'guides/notification-sinks' },
								{ label: 'Publish Lineage to OpenLineage', slug: 'guides/openlineage' },
								{ label: 'Move from openlineage-spark or Spline', slug: 'guides/move-from-openlineage-spark-or-spline' },
								{ label: 'Find Out What Changed Between Two Runs', slug: 'guides/finding-what-changed' },
								{ label: 'Fingerprint a Transformation', slug: 'guides/fingerprinting-transformations' },
							],
						},
						{
							label: 'See It Work',
							items: [
								{ label: 'View Verification Results', slug: 'guides/viewing-results' },
								{ label: 'Prove Enforcement with the Regression Pack', slug: 'guides/running-the-regression-pack' },
							],
						},
					],
				},
				{
					label: 'Concepts',
					items: [
						{ label: 'How Invaract Works', slug: 'concepts/how-invaract-works' },
						{ label: 'Data Contracts', slug: 'concepts/data-contracts' },
						{ label: 'Adapters: What Each Engine Can See', slug: 'concepts/adapters' },
						{ label: 'The Transformation IR', slug: 'concepts/transformation-ir' },
						{ label: 'Verification vs. Enforcement', slug: 'concepts/verification-vs-enforcement' },
						{ label: 'Guarantees and Limits', slug: 'concepts/guarantees' },
						{ label: 'One Contract, Three Engines', slug: 'concepts/one-contract-three-engines' },
						{ label: 'Fail-Closed by Default', slug: 'concepts/fail-closed' },
						{ label: 'What Invaract on Spark Cannot See', slug: 'concepts/what-invaract-cannot-see' },
						{ label: 'Fingerprint Security', slug: 'concepts/fingerprint-security' },
					],
				},
				{
					label: 'Reference',
					items: [
						{ label: 'What Each Engine Checks', slug: 'reference/what-each-engine-checks' },
						{ label: 'Contract Format', slug: 'reference/contract-format' },
						{ label: 'What Proves a Rule', slug: 'reference/what-proves-a-rule' },
						{ label: 'Configuration Settings', slug: 'reference/configuration' },
						{ label: 'Python Package API', slug: 'reference/python-api' },
						{ label: 'Python Formats and Storage', slug: 'reference/python-storage' },
						{ label: 'Connector Support', slug: 'reference/connector-support' },
						{ label: 'Spark Column Lineage Coverage', slug: 'reference/spark-column-lineage' },
						{ label: 'PySpark Column Lineage Coverage', slug: 'reference/pyspark-column-lineage' },
						{ label: 'Driver Memory', slug: 'reference/driver-memory' },
						{ label: 'Beam Check Time', slug: 'reference/beam-check-time' },
						{ label: 'Engine Version Support', slug: 'reference/spark-version-support' },
						{ label: 'Engine Capabilities', slug: 'reference/engine-capabilities' },
						{ label: 'Violation Types', slug: 'reference/violation-types' },
						{
							label: 'Organizational Policy Format',
							slug: 'reference/org-policy-format',
						},
						{ label: 'Dev Commands', slug: 'reference/dev-commands' },
					],
				},
				{
					label: 'Troubleshooting',
					items: [
						{ label: 'Common Problems', slug: 'troubleshooting/common-problems' },
						{ label: 'FAQ', slug: 'troubleshooting/faq' },
					],
				},
			],
		}),
	],
});
