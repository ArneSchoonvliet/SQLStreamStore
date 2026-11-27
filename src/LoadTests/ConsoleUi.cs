namespace LoadTests
{
    using System;
    using System.Collections.Generic;
    using System.IO;
    using System.Threading;
    using System.Threading.Tasks;

    // The little console UI the load tests need: coloured output, validated input and a numbered menu.

    internal static class Output
    {
        public static void WriteLine(string value) => Console.WriteLine(value);

        public static void WriteLine(ConsoleColor color, string value)
        {
            Console.ForegroundColor = color;
            Console.WriteLine(value);
            Console.ResetColor();
        }
    }

    internal static class Input
    {
        /// <summary>Asks until the answer is a whole number from <paramref name="min"/> to <paramref name="max"/>.</summary>
        public static int ReadInt(string prompt, int min, int max)
        {
            Prompt(prompt);

            while(true)
            {
                // Null means there is no more input (closed or redirected stdin): asking again would never end.
                var line = Console.ReadLine() ?? throw new EndOfStreamException("No more console input.");

                if(!int.TryParse(line, out var value))
                {
                    Prompt("Please enter an integer");
                }
                else if(value < min || value > max)
                {
                    Prompt($"Please enter an integer between {min} and {max} (inclusive)");
                }
                else
                {
                    return value;
                }
            }
        }

        /// <summary>Lets the user pick one of the values of <typeparamref name="TEnum"/> from a numbered list.</summary>
        public static TEnum ReadEnum<TEnum>(string prompt) where TEnum : struct, Enum
        {
            Output.WriteLine(prompt);

            var values = Enum.GetValues<TEnum>();
            for(var i = 0; i < values.Length; i++)
            {
                Output.WriteLine($"{i + 1}. {values[i]}");
            }

            return values[ReadInt("Choose an option:", 1, values.Length) - 1];
        }

        private static void Prompt(string prompt) => Console.Write(prompt.Trim() + " ");
    }

    internal sealed class Menu
    {
        private readonly List<(string Name, Func<CancellationToken, Task> Callback)> _options
            = new List<(string, Func<CancellationToken, Task>)>();

        public Menu Add(string name, Func<CancellationToken, Task> callback)
        {
            _options.Add((name, callback));
            return this;
        }

        /// <summary>Shows the options, waits for a choice and runs it.</summary>
        public Task Display(CancellationToken cancellationToken)
        {
            for(var i = 0; i < _options.Count; i++)
            {
                Output.WriteLine($"{i + 1}. {_options[i].Name}");
            }

            var choice = Input.ReadInt("Choose an option:", 1, _options.Count);

            return _options[choice - 1].Callback(cancellationToken);
        }
    }
}
