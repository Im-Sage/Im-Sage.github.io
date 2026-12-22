import { defineConfig } from 'vitepress'

// https://vitepress.dev/reference/site-config
export default defineConfig({
  lang: 'zh-CN',
  title: "Sage's Tech Notes",
  description: 'Go 后端与云原生工程实践',
  lastUpdated: true,

  themeConfig: {
    // 顶部导航栏
    nav: [
      { text: '首页', link: '/' },
      {
        text: 'CloudTask 复盘',
        activeMatch: '^/cloudtask/',
        items: [
          { text: '缓存一致性、singleflight 与限流容灾', link: '/cloudtask/cache-and-concurrency' },
          { text: '多副本布隆隐患与 PG 锁/索引排查', link: '/cloudtask/bloom-and-postgres' },
          { text: 'K8s 部署、安全基线与 CI/CD 闭环', link: '/cloudtask/k8s-and-cicd' }
        ]
      },
      {
        text: 'K8s Agent',
        activeMatch: '^/k8s-agent/',
        items: [
          { text: 'client-go 控制器与异常诊断设计', link: '/k8s-agent/informer-workqueue' },
          { text: '诊断现场采集：Pod Summary、Events 与末尾 Logs', link: '/k8s-agent/evidence-collector' },
          { text: '原生 HTTP Tool Calling 闭环：自主取证与推理', link: '/k8s-agent/openai-tool-calling' },
          { text: '故障归类、冷却去重、指数退避重试与 Webhook 闭环', link: '/k8s-agent/cooldown-retry-webhook' },
          { text: '自动化测试、集群内认证、最小 RBAC 与容器化 CI 闭环', link: '/k8s-agent/testing-rbac-ci' },
          { text: '双项目联动演练：CloudTask 隔离故障注入与集群内全链路闭环', link: '/k8s-agent/dual-project-drill' }
        ]
      }
    ],

    // 左侧目录树
    sidebar: [
      {
        text: 'CloudTask 项目复盘',
        collapsed: false,
        items: [
          {
            text: '1. 缓存一致性、singleflight 与限流容灾',
            link: '/cloudtask/cache-and-concurrency'
          },
          {
            text: '2. 多副本布隆隐患与 PG 锁/索引排查',
            link: '/cloudtask/bloom-and-postgres'
          },
          {
            text: '3. K8s 部署、安全基线与 CI/CD 闭环',
            link: '/cloudtask/k8s-and-cicd'
          }
        ]
      },
      {
        text: 'K8s Agent 专题',
        collapsed: false,
        items: [
          {
            text: '4. client-go 控制器与异常诊断设计',
            link: '/k8s-agent/informer-workqueue'
          },
          {
            text: '5. 诊断现场采集：Pod Summary、Events 与末尾 Logs',
            link: '/k8s-agent/evidence-collector'
          },
          {
            text: '6. 原生 HTTP Tool Calling 闭环：自主取证与推理',
            link: '/k8s-agent/openai-tool-calling'
          },
          {
            text: '7. 故障归类、冷却去重、指数退避重试与 Webhook 闭环',
            link: '/k8s-agent/cooldown-retry-webhook'
          },
          {
            text: '8. 自动化测试、集群内认证、最小 RBAC 与容器化 CI 闭环',
            link: '/k8s-agent/testing-rbac-ci'
          },
          {
            text: '9. 双项目联动演练：CloudTask 隔离故障注入与集群内全链路闭环',
            link: '/k8s-agent/dual-project-drill'
          }
        ]
      }
    ],

    // 本地全文搜索
    search: {
      provider: 'local',
      options: {
        translations: {
          button: {
            buttonText: '搜索文档',
            buttonAriaLabel: '搜索文档'
          },
          modal: {
            noResultsText: '无法找到相关结果',
            resetButtonTitle: '清除查询条件',
            footer: {
              selectText: '选择',
              navigateText: '切换',
              closeText: '关闭'
            }
          }
        }
      }
    },

    outline: {
      level: [2, 3],
      label: '目录'
    },

    docFooter: {
      prev: '上一篇',
      next: '下一篇'
    },

    lastUpdated: {
      text: '最后更新于'
    },

    returnToTopLabel: '回到顶部',
    sidebarMenuLabel: '菜单',
    darkModeSwitchLabel: '主题',

    socialLinks: [
      { icon: 'github', link: 'https://github.com/Im-Sage' }
    ]
  }
})
