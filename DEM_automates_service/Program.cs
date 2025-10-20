using System;
using System.Collections.Generic;
using System.Linq;
using System.ServiceProcess;
using System.Text;
using System.Threading.Tasks;

namespace DEM_automates_service
{
    internal static class Program
    {
        /// <summary>
        /// The main entry point for the application.
        /// </summary>
        static void Main(string[] args)
        {
            if (Environment.UserInteractive)
            {
                var host = new Service1();
                host.RunAsConsole();
            }
            else
            {
                ServiceBase.Run(new ServiceBase[] { new Service1() });
            }
        }
    }
}
